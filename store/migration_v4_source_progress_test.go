package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV4ExportResumeCursor(t *testing.T) {
	prior := &v4.Cursor{RawKey: []byte("key"), OriginalTS: 7}
	c := v4ExportCheckpoint{Sequence: 4, Next: v4CursorDigest(prior), Page: [32]byte{2}}
	require.True(t, c.accepts(5, prior, [32]byte{3}))
	require.False(t, c.accepts(6, prior, [32]byte{3}))
	require.False(t, c.accepts(4, prior, [32]byte{3}))
	prior.OriginalTS++
	require.False(t, c.accepts(5, prior, [32]byte{3}))
	require.False(t, c.accepts(5, nil, [32]byte{3}))
}

func TestV4ExportCheckpoint(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) { checkV4ExportCheckpoint(t, backend) })
	}
}

func checkV4ExportCheckpoint(t *testing.T, backend string) {
	t.Helper()
	ctx := t.Context()
	f := openParticipantFixture(t, backend, t.TempDir(), v4SourceRole)
	p, _ := f.seedLayout(t, v4SourceRole, 5, true)
	_, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	h := projectionHeader("m", "z", p.Hold.Floor, p.Cut)
	h.JobID, h.OwnershipGeneration = p.JobID, p.OwnershipGeneration
	h.SourceGroupID, h.TargetGroupID = p.Source.Group, p.Target.Group
	h.SourceLineage, h.TargetLineage = p.Hold.Source.Lineage[:], bytes.Repeat([]byte{2}, 32)
	h.SourceConfigurationIndex, h.TargetConfigurationIndex = p.ConfigurationIndex, 2
	h.SourceHoldID, h.TargetHoldID = p.Hold.MigrationV4HoldID(), []byte("target")
	raw := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	job, err := newV4Staging(raw, verifyV4Fixture)
	require.NoError(t, err)
	auth := v4TestPageAuthority(job, p.Profile, nil)
	auth.ResolveSource = ordinaryV4Fixture
	stage := func(index, seq uint64, bad bool) error {
		return f.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			tr, err := OpenMigrationV4Transfer(tx, f.RaftControlMetadataStore, h.SourceGroupID, raw, p.Profile, auth)
			if err != nil {
				return err
			}
			page, evidence, err := tr.ExportPageEvidence(1, nil)
			if err != nil {
				return err
			}
			if bad {
				evidence.Digest[0]++
			}
			got, err := tr.StageExportPage(seq, nil, evidence.Digest)
			if err == nil && !bytes.Equal(got, page) {
				return errV4Stream
			}
			return err
		})
	}
	require.ErrorIs(t, stage(10, 1, false), errV4ParticipantEvidence)
	owners := []MigrationOwnershipState{fixtureV4SourceOwner(p)}
	switch s := f.MVCCStore.(type) {
	case *mvccStore:
		s.migrationOwnership = owners
	case *pebbleStore:
		encoded, err := encodeMigrationOwnership(owners)
		require.NoError(t, err)
		require.NoError(t, s.db.Set(s.keys.meta(migrationOwnershipMetaKeyBytes), encoded, pebble.Sync))
	}
	require.ErrorIs(t, stage(10, 2, false), errV4Stream)
	require.ErrorIs(t, stage(10, 1, true), errV4Stream)
	require.NoError(t, stage(10, 1, false))
	read := func(key []byte) []byte {
		v, err := f.ReadRaftControlMetadata(ctx, key)
		require.NoError(t, err)
		return bytes.Clone(v)
	}
	key := job.key('x', 0)
	checkpoint, budget := read(key), read([]byte(v4ControlBudgetKey))
	var progress v4ExportCheckpoint
	require.NoError(t, binary.Read(bytes.NewReader(checkpoint), binary.BigEndian, &progress))
	require.EqualValues(t, 1, progress.Sequence)
	require.Equal(t, v4PageChain(progress.Seed, progress.Page, false), progress.Chain)
	require.Zero(t, progress.Next)
	image := participantImage(t, f)
	dst := openParticipantFixture(t, backend, t.TempDir(), v4SourceRole)
	require.NoError(t, dst.Restore(bytes.NewReader(image)))
	f = dst
	require.NoError(t, stage(11, 1, false))
	require.ErrorIs(t, stage(12, 2, false), errV4Stream)
	require.Equal(t, checkpoint, read(key))
	require.Equal(t, budget, read([]byte(v4ControlBudgetKey)))
}
