package store

import (
	"bytes"
	"context"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func terminalV4Participant(t *testing.T, role string) (*pebbleStore, v4ParticipantPrepare) {
	t.Helper()
	f := openParticipantFixture(t, "pebble", t.TempDir(), role)
	p, e := f.seedLayout(t, role, 5, true)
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
		tr, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, raw, p.Profile, auth)
		require.NoError(t, err)
		_, evidence[1], err = tr.ExportPageEvidence(1, nil)
		require.NoError(t, err)
		page, err = tr.StageExportPage(1, nil, evidence[1].Digest)
		require.NoError(t, err)
		end, err := tr.SourceSeal()
		require.NoError(t, err)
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
	apply(15, func(tr *MigrationV4Transfer) error {
		_, err := tr.StagePage(page, evidence[1].Digest)
		return err
	})
	right, err = dst.ReadV4TerminalCut(ctx, q.Target, q.JobID, brackets)
	require.NoError(t, err)
	_, err = d.V4TerminalDigest(left, right, testV4Codec, h)
	require.Error(t, err)
	apply(16, func(tr *MigrationV4Transfer) error { return tr.StageSeal(seal) })
	right, err = dst.ReadV4TerminalCut(ctx, q.Target, q.JobID, brackets)
	require.NoError(t, err)
	digest, err := d.V4TerminalDigest(left, right, testV4Codec, h)
	require.NoError(t, err)
	require.NotZero(t, digest)
	right.transfer[string(job.key('d', 0))][33]++
	_, err = d.V4TerminalDigest(left, right, testV4Codec, h)
	require.Error(t, err)
}
