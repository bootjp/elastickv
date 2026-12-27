package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestActiveV2StartupVerifiesReopenedStore(t *testing.T) {
	t.Setenv(fsmSyncModeEnv, "nosync")
	for _, name := range []string{"flush replay and reopen writable", "reject missing format marker"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s := openTestMemComparableStore(t, pebbleMemComparableKeys)
			before := s.db
			cut := startupMigrationCutFixture()
			a := cut.Activation
			require.NoError(t, s.ApplyRaftEntry(ctx, a.Index, func(ctx context.Context) error {
				return s.StageMVCCActivation(ctx, a)
			}))
			key := []byte("replayed")
			require.NoError(t, s.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
				{Key: key, Value: []byte("recovered"), Op: OpTypePut},
			}, nil, 0, 1, cut.Commit))
			if name == "reject missing format marker" {
				require.NoError(t, os.Remove(filepath.Join(s.dir, mvccV2FormatFile)))
				require.ErrorContains(t, s.CompleteMVCCStartupMigration(ctx, cut), "MVCC v2 required")
				require.Nil(t, s.db)
				// Check the flushed cut before a writable open can flush
				// any remaining WAL replay.
				db, err := openMigrationDB(s.dir, mvccV2Comparer)
				require.NoError(t, err)
				defer func() { require.NoError(t, db.Close()) }()
				it, err := db.NewIter(&pebble.IterOptions{OnlyReadGuaranteedDurable: true})
				require.NoError(t, err)
				defer func() { require.NoError(t, it.Close()) }()
				appliedKey := pebbleMemComparableKeys.meta(metaAppliedIndexBytes)
				require.True(t, it.SeekGE(appliedKey))
				require.Equal(t, appliedKey, it.Key())
				require.Equal(t, binary.LittleEndian.AppendUint64(nil, cut.Commit), it.Value())
				return
			}

			require.NoError(t, s.CompleteMVCCStartupMigration(ctx, cut))
			require.True(t, before != s.db, "startup must replace the recovered Pebble handle")
			value, err := s.GetAt(ctx, key, 1)
			require.NoError(t, err)
			require.Equal(t, []byte("recovered"), value)
			require.NoError(t, s.PutAt(ctx, key, []byte("runtime"), 2, 0))
		})
	}
}

func TestActiveV2StartupReadbackRejectsMismatchedAppliedIndex(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	const persistedIndex = 10
	const format = pebbleMemComparableKeys
	require.NoError(t, writeSnapshotCandidate(dir, format, false, func(db *pebble.DB) error {
		if err := writePebbleUint64(db, format.meta(metaAppliedIndexBytes), persistedIndex, pebble.Sync); err != nil {
			return err
		}
		return db.Flush()
	}))

	s := &pebbleStore{dir: dir}
	cut := MVCCStartupCut{Commit: persistedIndex - 1}
	require.ErrorContains(t, s.verifyRecoveredV2(t.Context(), cut), "reopened FSM applied index differs from the verified Raft commit")
	cut.Commit = persistedIndex
	require.NoError(t, s.verifyRecoveredV2(t.Context(), cut))
}

func TestMVCCStartupMigrationRejectsWrongCutAndReopensV2(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "fsm.db")
	s, err := newPebbleStoreInFormat(dir, pebbleMemComparableKeys)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s != nil {
			require.NoError(t, s.Close())
		}
	})
	require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("older"), 1, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a\x00"), []byte("extension"), 100, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("latest"), 110, 0))
	cut := startupMigrationCutFixture()
	a := cut.Activation
	require.ErrorContains(t, s.CompleteMVCCStartupMigration(ctx, cut), "FSM activation differs")
	require.NoError(t, s.ApplyRaftEntry(ctx, a.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, a)
	}))
	// OCC uses logical versions on both sides of an authenticated restart.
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

func TestTTLDoesNotResurrectOlderVersionAcrossV2Migration(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "fsm.db")
	s, err := newPebbleStoreInFormat(dir, pebbleMemComparableKeys)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	key := []byte("ttl/history")
	require.NoError(t, s.PutAt(ctx, key, []byte("older-live"), 100, 0))
	require.NoError(t, s.PutAt(ctx, key, []byte("newer-expiring"), 200, 250))
	checkPhysicalVersions := func() {
		t.Helper()
		checkMigrationValue(t, s.db, s.keys.point(key, 100), encodeValue([]byte("older-live"), false, 0, encStateCleartext))
		checkMigrationValue(t, s.db, s.keys.point(key, 200), encodeValue([]byte("newer-expiring"), false, 250, encStateCleartext))
	}
	checkPhysicalVersions()

	check := func(stage string, beforeCleanup bool) {
		t.Helper()
		if beforeCleanup {
			value, getErr := s.GetAt(ctx, key, 249)
			require.NoError(t, getErr, stage)
			require.Equal(t, []byte("newer-expiring"), value, stage)
		}
		for _, ts := range []uint64{250, 300} {
			_, getErr := s.GetAt(ctx, key, ts)
			require.ErrorIs(t, getErr, ErrKeyNotFound, stage)
			rows, scanErr := s.ScanAt(ctx, []byte("ttl/"), []byte("ttl0"), 10, ts)
			require.NoError(t, scanErr, stage)
			require.Empty(t, rows, stage)
		}
	}
	check("before cleanup", true)
	cut := startupMigrationCutFixture()
	require.NoError(t, s.ApplyRaftEntry(ctx, cut.Activation.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, cut.Activation)
	}))
	require.NoError(t, s.SetDurableAppliedIndex(cut.Commit))
	require.NoError(t, s.CompleteMVCCStartupMigration(ctx, cut))
	require.Equal(t, pebbleMemComparableKeys, s.keys)
	checkPhysicalVersions()
	check("activated v2 before cleanup", true)
	require.NoError(t, s.Compact(ctx, 250))
	_, closer, err := s.db.Get(s.keys.point(key, 100))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	check("activated v2 after cleanup", false)
	require.NoError(t, s.Close())
	s, err = newPebbleStoreInFormat(dir, pebbleMemComparableKeys)
	require.NoError(t, err)
	require.NoError(t, s.CompleteMVCCStartupMigration(ctx, cut))
	check("activated v2 after reopen", false)
}

func TestMVCCSnapshotCannotDropActivatedRules(t *testing.T) {
	ctx := t.Context()
	current := openTestMemComparableStore(t, pebbleMemComparableKeys)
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
	legacy := openTestMemComparableStore(t, pebbleMemComparableKeys)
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

func TestWaitingMVCCFSMResumesBeforeAndAfterPublication(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	binding := [32]byte{1}
	// Simulate interruption after writing a candidate but before its rename.
	// A retry must ignore the unpublished candidate, even if it looks valid.
	stage, err := makeSiblingTempDir(dir, waitingMVCCFSMStage)
	require.NoError(t, err)
	require.NoError(t, writeSnapshotCandidate(stage, pebbleMemComparableKeys, false, func(db *pebble.DB) error {
		return db.Set(waitingMVCCFSMEnrollmentKey, []byte("other enrollment"), pebble.Sync)
	}))

	for range 2 {
		st, err := OpenWaitingRaftPebbleStore(dir, binding)
		require.NoError(t, err)
		fsm := testutil.RequireType[*pebbleStore](t, st)
		require.NoError(t, fsm.VerifyMVCCWaitingFSM(binding))
		require.ErrorContains(t, fsm.VerifyMVCCWaitingFSM([32]byte{2}), "differs from the authenticated WAL receipt")
		require.NoError(t, fsm.Close())
	}
	_, err = os.Stat(stage)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestWaitingMVCCFSMRejectsUnboundExistingImage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	require.NoError(t, writeSnapshotCandidate(dir, pebbleMemComparableKeys, false, func(db *pebble.DB) error {
		return db.LogData(nil, pebble.Sync)
	}))
	for range 2 {
		binding := [32]byte{1}
		st, err := OpenWaitingRaftPebbleStore(dir, binding)
		require.NoError(t, err)
		fsm := testutil.RequireType[*pebbleStore](t, st)
		require.ErrorContains(t, fsm.VerifyMVCCWaitingFSM(binding), "enrollment evidence is missing")
		require.NoError(t, fsm.Close())
	}
}

func TestWaitingMVCCFSMRejectsExtraData(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	binding := [32]byte{1}
	st, err := OpenWaitingRaftPebbleStore(dir, binding)
	require.NoError(t, err)
	fsm := testutil.RequireType[*pebbleStore](t, st)
	t.Cleanup(func() { require.NoError(t, fsm.Close()) })
	require.NoError(t, fsm.db.Set(fsm.keys.point([]byte("data"), 1), []byte("value"), pebble.Sync))
	require.ErrorContains(t, fsm.VerifyMVCCWaitingFSM(binding), "requires an empty v2 FSM")
}

func startupMigrationCutFixture() MVCCStartupCut {
	a := MVCCActivation{Group: 7, Index: 8, Term: 3, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	return MVCCStartupCut{Activation: a, Commit: 9, WALDigest: [32]byte{3}}
}
func checkMigrationValue(t *testing.T, db *pebble.DB, key, want []byte) {
	t.Helper()
	got, closer, err := db.Get(key)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoError(t, closer.Close())
}
