package store

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCStartupMigrationRejectsWrongCutAndReopensV2(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "fsm.db")
	s, err := newPebbleStoreInFormat(dir, pebbleLegacyKeys)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s != nil {
			require.NoError(t, s.Close())
		}
	})
	require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("older"), 1, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a\x00"), []byte("extension"), 100, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("latest"), 110, 0))
	a := MVCCActivation{Group: 7, Index: 8, Term: 3, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	cut := MVCCStartupCut{Activation: a, Commit: 9, WALDigest: [32]byte{3}}
	require.ErrorContains(t, s.CompleteMVCCStartupMigration(ctx, cut), "FSM activation differs")
	require.NoError(t, s.ApplyRaftEntry(ctx, a.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, a)
	}))
	// The logical OCC rules take effect while this replica still writes v1.
	require.ErrorIs(t, s.ApplyMutationsRaftAt(ctx,
		[]*KVPairMutation{{Key: []byte("a"), Value: []byte("stale"), Op: OpTypePut}}, nil, 105, 111, 9), ErrWriteConflict)
	require.ErrorContains(t, s.CompleteMVCCStartupMigration(ctx, cut), "FSM applied index differs")
	require.NoError(t, s.SetDurableAppliedIndex(9))
	wrong := cut
	wrong.Activation.EntryDigest[0]++
	require.ErrorContains(t, s.CompleteMVCCStartupMigration(ctx, wrong), "FSM activation differs")
	require.NoError(t, s.CompleteMVCCStartupMigration(ctx, cut))
	require.Equal(t, pebbleMemComparableKeys, s.keys)
	require.NoError(t, s.Close())
	s, err = newPebbleStoreInFormat(dir, pebbleMemComparableKeys)
	require.NoError(t, err)
	require.NoError(t, s.CompleteMVCCStartupMigration(ctx, cut))
	actual, present, err := s.ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, a, actual)
	value, err := s.GetAt(ctx, []byte("a"), 111)
	require.NoError(t, err)
	require.Equal(t, []byte("latest"), value)
}

func TestMVCCSnapshotCannotDropActivatedRules(t *testing.T) {
	ctx := t.Context()
	current := openTestMemComparableStore(t, pebbleLegacyKeys)
	activation := MVCCActivation{Index: 8, ConfigurationIndex: 1, Term: 3,
		Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	require.NoError(t, current.ApplyRaftEntry(ctx, activation.Index, func(ctx context.Context) error {
		return current.StageMVCCActivation(ctx, activation)
	}))
	create := func(s *pebbleStore) *bytes.Reader {
		snap, err := s.Snapshot()
		require.NoError(t, err)
		var stream bytes.Buffer
		_, err = snap.WriteTo(&stream)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		return bytes.NewReader(stream.Bytes())
	}
	legacy := openTestMemComparableStore(t, pebbleLegacyKeys)
	commit := 0
	publish := func() error { commit++; return nil }
	require.ErrorContains(t, current.RestoreWithRaftSnapshotCommitAt(create(legacy), 10, publish),
		"without its matching proof")
	require.Zero(t, commit)
	require.NoError(t, current.RestoreWithRaftSnapshotCommitAt(create(current), 10, publish))
	require.Equal(t, 1, commit)
	got, present, err := current.ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, activation, got)
}
