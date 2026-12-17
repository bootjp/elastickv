package store

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func terminalV4Participant(t *testing.T, role string) (*pebbleStore, v4ParticipantPrepare) {
	t.Helper()
	f := openParticipantFixture(t, "pebble", t.TempDir(), role)
	p, e := f.seedHistory(t, role, 5, true, true)
	p.DrainedBracketID = 42
	e.Fence = p.v4ParticipantFence
	f.putEvidence(t, 9, e)
	_, err := applyV4ParticipantPrepare(t.Context(), f, 10, p)
	require.NoError(t, err)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	if role == v4SourceRole {
		owners, err := encodeMigrationOwnership([]MigrationOwnershipState{fixtureV4SourceOwner(p)})
		require.NoError(t, err)
		require.NoError(t, db.db.Set(db.keys.meta(migrationOwnershipMetaKeyBytes), owners, pebble.Sync))
	}
	return db, p
}

func TestV4SplitActivationRejectsLegacyLayout(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	ctx := t.Context()
	require.ErrorIs(t, db.CheckV4SplitActivation(ctx, fixtureParticipantIdentity(v4SourceRole)), ErrNotSupported)
	p, _ := f.seedLayout(t, v4SourceRole, 5, false)
	require.ErrorIs(t, db.CheckV4SplitActivation(ctx, p.Source), ErrNotSupported)
}

func TestV4TerminalDigest(t *testing.T) {
	ctx := t.Context()
	src, p := terminalV4Participant(t, v4SourceRole)
	dst, q := terminalV4Participant(t, v4TargetRole)
	require.NoError(t, src.CheckV4SplitActivation(ctx, p.Source))
	require.ErrorIs(t, src.CheckV4SplitActivation(ctx, q.Target), ErrNotSupported)
	require.NoError(t, dst.CheckV4SplitActivation(ctx, q.Target))
	require.ErrorIs(t, dst.CheckV4SplitActivation(ctx, p.Source), ErrNotSupported)
	left, err := src.ReadV4PreparedCut(ctx, p.Source, p.JobID)
	require.NoError(t, err)
	right, err := dst.ReadV4PreparedCut(ctx, q.Target, q.JobID)
	require.NoError(t, err)
	d, err := V4DecisionFromCuts(left, right, p.JobID, p.Attempt)
	require.NoError(t, err)
	h := projectionHeader("m", "z", p.Hold.Floor, p.Cut)
	h.JobID, h.OwnershipGeneration = p.JobID, p.OwnershipGeneration
	h.SourceGroupID, h.TargetGroupID = p.Source.Group, p.Target.Group
	h.SourceLineage, h.TargetLineage = p.Hold.Source.Lineage[:], q.Hold.Source.Lineage[:]
	h.SourceConfigurationIndex, h.TargetConfigurationIndex = p.ConfigurationIndex, q.ConfigurationIndex
	h.SourceHoldID, h.TargetHoldID = p.Hold.MigrationV4HoldID(), q.Hold.MigrationV4HoldID()
	binding, err := d.TransferBinding(left, right, left.sourceOwner.minWriteTSExclusive, p.DrainedBracketID)
	require.NoError(t, err)
	require.ErrorIs(t, binding.VerifyIndexed(ctx, src, p.Source, p.ConfigurationIndex, p.DrainedBracketID, h), ErrRaftControlScopeRequired)
	raw := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: d.PairDigest[:]})
	verify := func(a *v4.AuthenticatedHeader) error {
		if !bytes.Equal(a.AuthorityProof, d.PairDigest[:]) {
			return ErrMigrationOwnership
		}
		return nil
	}
	job, err := newV4Staging(raw, verify)
	require.NoError(t, err)
	evidence := make(map[uint64]MigrationV4PageEvidence)
	auth := v4TestPageAuthority(job, p.Profile, evidence)
	auth.VerifyHeader, auth.ResolveSource = verify, ordinaryV4Fixture
	var page, seal []byte
	require.NoError(t, src.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		verify := func(b V4TransferBinding, config uint64) error {
			return b.VerifyIndexed(tx, src, p.Source, config, p.DrainedBracketID, h)
		}
		require.NoError(t, verify(binding, p.ConfigurationIndex))
		require.Error(t, verify(binding, p.ConfigurationIndex+1))
		swapped := binding
		swapped.TargetReceipt = binding.SourceReceipt
		require.Error(t, verify(swapped, p.ConfigurationIndex))
		changed := binding
		changed.Decision.PairDigest[0]++
		require.Error(t, verify(changed, p.ConfigurationIndex))
		require.Error(t, binding.VerifyIndexed(tx, src, p.Target, q.ConfigurationIndex, p.DrainedBracketID, h))
		tr, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, raw, p.Profile, auth)
		require.NoError(t, err)
		_, evidence[1], err = tr.ExportPageEvidence(1, nil)
		require.NoError(t, err)
		preview, before, err := tr.PreviewExport(V4ResumePoint{Sequence: 1})
		require.NoError(t, err)
		require.Nil(t, before)
		page, err = tr.StageExportPage(1, nil, evidence[1].Digest)
		require.NoError(t, err)
		require.Equal(t, page, preview)
		end, err := tr.SourceSeal()
		require.NoError(t, err)
		bounded, err := tr.SourceCheckpointSeal()
		require.NoError(t, err)
		require.Equal(t, end, bounded)
		seal = v4Wire(t, end)
		return nil
	}))
	left, err = src.ReadV4PreparedCut(ctx, p.Source, p.JobID)
	require.NoError(t, err)
	require.Nil(t, left.transfer)
	brackets := []uint64{h.BracketID}
	left, err = src.ReadV4TerminalCut(ctx, p.Source, p.JobID, brackets)
	require.NoError(t, err)
	_, err = d.V4TerminalDigest(left, right, testV4Codec, h)
	require.Error(t, err)
	apply := func(index uint64, fn func(*MigrationV4Transfer) error) {
		t.Helper()
		require.NoError(t, dst.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			require.NoError(t, binding.VerifyIndexed(tx, dst, q.Target, q.ConfigurationIndex, q.DrainedBracketID, h))
			tr, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, raw, p.Profile, auth)
			if err != nil {
				return err
			}
			return fn(tr)
		}))
	}
	apply(14, func(tr *MigrationV4Transfer) error {
		_, err := tr.StageHeader()
		return err
	})
	witness, err := left.ExportWitness(h.BracketID, page)
	require.NoError(t, err)
	rollback := errors.New("end preview")
	require.ErrorIs(t, src.ApplyRaftEntry(ctx, 12, func(tx context.Context) error {
		tr, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, raw, p.Profile, auth)
		require.NoError(t, err)
		again, proof, err := tr.PreviewExport(V4ResumePoint{Sequence: 1})
		require.NoError(t, err)
		require.Equal(t, page, again)
		require.Equal(t, witness, proof)
		return rollback
	}), rollback)
	_, err = left.ExportWitness(h.BracketID, []byte("uncommitted"))
	require.Error(t, err)
	tampered := bytes.Clone(witness)
	tampered[42]++
	require.ErrorIs(t, dst.ApplyRaftEntry(ctx, 15, func(tx context.Context) error {
		tr, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, raw, p.Profile, auth)
		require.NoError(t, err)
		return tr.StageCheckpointPage(page, tampered)
	}), errV4Stream)
	apply(15, func(tr *MigrationV4Transfer) error { return tr.StageCheckpointPage(page, witness) })
	for _, db := range []*pebbleStore{src, dst} {
		image, err := db.dataImage()
		require.NoError(t, err)
		require.NoError(t, image.verifyReplacement(memoryDataImage(nil)))
		missing := image
		missing.sealProgress = maps.Clone(image.sealProgress)
		delete(missing.sealProgress, string(job.key('g', 0)))
		require.ErrorIs(t, missing.verifyReplacement(memoryDataImage(nil)), errV4Stream)
	}
	right, err = dst.ReadV4TerminalCut(ctx, q.Target, q.JobID, brackets)
	require.NoError(t, err)
	_, err = d.V4TerminalDigest(left, right, testV4Codec, h)
	require.Error(t, err)
	apply(16, func(tr *MigrationV4Transfer) error {
		point, err := tr.ResumeTarget()
		require.NoError(t, err)
		require.True(t, point.Terminal)
		require.Equal(t, uint64(2), point.Sequence)
		return tr.StageCheckpointSeal(seal)
	})
	right, err = dst.ReadV4TerminalCut(ctx, q.Target, q.JobID, brackets)
	require.NoError(t, err)
	digest, err := d.V4TerminalDigest(left, right, testV4Codec, h)
	require.NoError(t, err)
	require.NotZero(t, digest)
	right.transfer[string(job.key('d', 0))][33]++
	_, err = d.V4TerminalDigest(left, right, testV4Codec, h)
	require.Error(t, err)
}
