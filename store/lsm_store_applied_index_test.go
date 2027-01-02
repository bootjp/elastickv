package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

// pebbleStoreApplied is the local narrowed view of pebbleStore that
// the applied-index tests reach for. We keep the type assertion
// behind a helper so renames of the unexported struct don't cascade
// into every test.
func pebbleStoreApplied(t *testing.T, st MVCCStore) *pebbleStore {
	t.Helper()
	ps, ok := st.(*pebbleStore)
	require.True(t, ok, "expected *pebbleStore, got %T", st)
	return ps
}

// newApplyIndexPebbleStore creates a fresh pebbleStore in a temp dir
// for one applied-index test. Caller closes via t.Cleanup.
func newApplyIndexPebbleStore(t *testing.T) MVCCStore {
	t.Helper()
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, st.Close())
		require.NoError(t, os.RemoveAll(dir))
	})
	return st
}

// TestLastAppliedIndex_MissingMetaKey covers the "(0, false, nil)"
// branch — the strictly-additive fallback that lets the cold-start
// skip gate degrade to full restore for fsm.db files that have not
// yet been mutated through a raft-Apply (pre-upgrade fsm.db, freshly
// restored store).
func TestLastAppliedIndex_MissingMetaKey(t *testing.T) {
	t.Parallel()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	idx, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.False(t, present, "fresh store must report (false) for missing meta key")
	require.Equal(t, uint64(0), idx, "missing key must surface as 0")
}

// TestSetDurableAppliedIndex_RoundTrip pins the meta key via the
// snapshot-persist writer seam and verifies LastAppliedIndex returns
// the same value with present=true. Confirms the
// pebble.Sync-unconditionally commit and the little-endian encoding
// round-trip.
func TestSetDurableAppliedIndex_RoundTrip(t *testing.T) {
	t.Parallel()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const wantIdx uint64 = 0xDEAD_BEEF_CAFE_F00D
	require.NoError(t, ps.SetDurableAppliedIndex(wantIdx))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "after SetDurableAppliedIndex the key must be present")
	require.Equal(t, wantIdx, got, "round-trip must preserve the full uint64")
}

// TestApplyMutationsRaftAt_BundlesMetaAppliedIndex verifies that a
// raft-Apply data mutation bundles metaAppliedIndex in the SAME
// pebble.Batch as the data (and metaLastCommitTS). After the apply,
// LastAppliedIndex must reflect the entry index passed in.
func TestApplyMutationsRaftAt_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const entryIdx uint64 = 42
	muts := []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("k1"), Value: []byte("v1")},
		{Op: OpTypePut, Key: []byte("k2"), Value: []byte("v2")},
	}
	const ts uint64 = 100
	require.NoError(t, ps.ApplyMutationsRaftAt(ctx, muts, nil, ts, ts, entryIdx))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "ApplyMutationsRaftAt must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)

	// Confirm the data also landed (sanity check the bundling did not
	// drop the data path).
	val, err := ps.GetAt(ctx, []byte("k1"), ts)
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), val)
}

func TestApplyMutationsRaftAt_DistinctEntryWithSameTimestampIsNotReplay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	key := []byte("jepsen-list")
	itemKey := ListItemKey(key, 43)
	deltaKey := ListMetaDeltaKey(key, 100, 0)
	appendAt := func(value string) []*KVPairMutation {
		return []*KVPairMutation{
			{Op: OpTypePut, Key: itemKey, Value: []byte(value)},
			{Op: OpTypePut, Key: deltaKey, Value: MarshalListMetaDelta(ListMetaDelta{LenDelta: 1})},
		}
	}

	require.NoError(t, st.ApplyMutationsRaftAt(ctx, appendAt("45"), nil, 99, 100, 10))
	err := st.ApplyMutationsRaftAt(ctx, appendAt("44"), nil, 99, 100, 11)
	require.ErrorIs(t, err, ErrWriteConflict, "a distinct append must not be acknowledged as a replay")
	got, err := st.GetAt(ctx, itemKey, 100)
	require.NoError(t, err)
	require.Equal(t, []byte("45"), got)
}

func TestPromoteVersions_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	stage := func(raw string) []byte {
		return append([]byte("stage|"), []byte(raw)...)
	}
	targetKey := func(staged []byte) ([]byte, bool) {
		return bytes.TrimPrefix(staged, []byte("stage|")), bytes.HasPrefix(staged, []byte("stage|"))
	}
	prefix := []byte("stage|")

	require.NoError(t, ps.PutAt(ctx, stage("k"), []byte("v10"), 10, 0))

	const entryIdx uint64 = 77
	result, err := ps.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:        9,
		AppliedIndex: entryIdx,
		StartKey:     prefix,
		EndKey:       PrefixScanEnd(prefix),
		MaxVersions:  10,
		TargetKey:    targetKey,
	})
	require.NoError(t, err)
	require.True(t, result.Done)
	require.Equal(t, uint64(1), result.PromotedRows)

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "PromoteVersions must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)

	val, err := ps.GetAt(ctx, []byte("k"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("v10"), val)
	_, err = ps.GetAt(ctx, stage("k"), 10)
	require.ErrorIs(t, err, ErrKeyNotFound)

	const retryEntryIdx uint64 = 78
	retry, err := ps.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:        9,
		AppliedIndex: retryEntryIdx,
		StartKey:     prefix,
		EndKey:       PrefixScanEnd(prefix),
		MaxVersions:  10,
		TargetKey:    targetKey,
	})
	require.NoError(t, err)
	require.True(t, retry.Done)
	require.Equal(t, uint64(1), retry.TotalPromotedRows)

	got, present, err = ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "completed PromoteVersions retry must persist metaAppliedIndex")
	require.Equal(t, retryEntryIdx, got)
}

func TestImportVersionsRaft_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const entryIdx uint64 = 123
	result, err := ps.ImportVersionsRaft(ctx, ImportVersionsOptions{
		JobID:        9,
		AppliedIndex: entryIdx,
		BracketID:    1,
		BatchSeq:     1,
		Cursor:       []byte("c1"),
		Versions: []MVCCVersion{
			{Key: []byte("stage|k"), CommitTS: 100, Value: []byte("v100")},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []byte("c1"), result.AckedCursor)
	require.Equal(t, uint64(100), result.MaxImportedTS)

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "ImportVersionsRaft must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)

	val, err := ps.GetAt(ctx, []byte("stage|k"), 100)
	require.NoError(t, err)
	require.Equal(t, []byte("v100"), val)

	const retryEntryIdx uint64 = 124
	duplicate, err := ps.ImportVersionsRaft(ctx, ImportVersionsOptions{
		JobID:        9,
		AppliedIndex: retryEntryIdx,
		BracketID:    1,
		BatchSeq:     1,
		Cursor:       []byte("ignored"),
		Versions: []MVCCVersion{
			{Key: []byte("stage|k"), CommitTS: 100, Value: []byte("changed")},
		},
	})
	require.NoError(t, err)
	require.True(t, duplicate.Duplicate)
	require.Equal(t, []byte("c1"), duplicate.AckedCursor)

	got, present, err = ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "duplicate ImportVersionsRaft retry must still advance metaAppliedIndex")
	require.Equal(t, retryEntryIdx, got)

	val, err = ps.GetAt(ctx, []byte("stage|k"), 100)
	require.NoError(t, err)
	require.Equal(t, []byte("v100"), val, "duplicate import must not rewrite the acknowledged batch")
}

func TestRetireMigrationRaft_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	_, err := ps.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 1,
		BatchSeq:  1,
		Cursor:    []byte("old"),
		Versions: []MVCCVersion{
			{Key: []byte("stage|k"), CommitTS: 100, Value: []byte("v100")},
		},
	})
	require.NoError(t, err)
	seedPromotionState(t, ctx, ps, 9, []byte("promote|"), []byte("promoted"))

	const entryIdx uint64 = 125
	require.NoError(t, ps.RetireMigrationRaft(ctx, 9, entryIdx))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "RetireMigrationRaft must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)

	floor, err := ps.MigrationHLCFloor(ctx, 9)
	require.NoError(t, err)
	require.Zero(t, floor)
	state, ok, err := ps.MigrationPromotionState(ctx, 9)
	require.NoError(t, err)
	require.False(t, ok, "promotion state must be retired, got %+v", state)

	again, err := ps.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 1,
		BatchSeq:  1,
		Cursor:    []byte("fresh"),
	})
	require.NoError(t, err)
	require.False(t, again.Duplicate, "retired import ack must not force duplicate detection")
	require.Equal(t, []byte("fresh"), again.AckedCursor)

	val, err := ps.GetAt(ctx, []byte("stage|k"), 100)
	require.NoError(t, err)
	require.Equal(t, []byte("v100"), val, "retirement must leave imported data intact")
}

func TestApplyMutationsRaftAt_EqualVersionWithoutRaftIndexIsNotReplay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	muts := []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("k1"), Value: []byte("v1")},
		{Op: OpTypePut, Key: []byte("k2"), Value: []byte("v2")},
	}
	const (
		startTS  uint64 = 100
		commitTS uint64 = 200
		entryIdx uint64 = 42
	)

	require.NoError(t, ps.ApplyMutations(ctx, muts, nil, commitTS, commitTS))
	var staleAppliedIndex [8]byte
	binary.LittleEndian.PutUint64(staleAppliedIndex[:], entryIdx-1)
	require.NoError(t, ps.db.Set(pebbleMemComparableKeys.meta(metaAppliedIndexBytes), staleAppliedIndex[:], pebble.Sync))

	require.ErrorIs(t, ps.ApplyMutationsRaftAt(ctx, muts, nil, startTS, commitTS, entryIdx), ErrWriteConflict)

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, entryIdx-1, got)

	val, err := ps.GetAt(ctx, []byte("k1"), commitTS)
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), val)
}

func TestApplyMutationsRaftAt_AlreadyLandedRequiresEveryMutationKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const (
		startTS  uint64 = 100
		commitTS uint64 = 200
		entryIdx uint64 = 42
	)
	require.NoError(t, ps.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("a"), Value: []byte("old-a")},
		{Op: OpTypePut, Key: []byte("b"), Value: []byte("old-b")},
	}, nil, commitTS, commitTS))

	var staleAppliedIndex [8]byte
	binary.LittleEndian.PutUint64(staleAppliedIndex[:], entryIdx-1)
	require.NoError(t, ps.db.Set(pebbleMemComparableKeys.meta(metaAppliedIndexBytes), staleAppliedIndex[:], pebble.Sync))

	err := ps.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("a"), Value: []byte("new-a")},
		{Op: OpTypePut, Key: []byte("c"), Value: []byte("new-c")},
	}, nil, startTS, commitTS, entryIdx)
	require.ErrorIs(t, err, ErrWriteConflict)

	got, present, idxErr := ps.LastAppliedIndex()
	require.NoError(t, idxErr)
	require.True(t, present)
	require.Equal(t, entryIdx-1, got)

	_, getErr := ps.GetAt(ctx, []byte("c"), commitTS)
	require.ErrorIs(t, getErr, ErrKeyNotFound)
}

func TestApplyMutationsRaftAt_AlreadyLandedFastPathDoesNotHideConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	require.NoError(t, ps.PutAt(ctx, []byte("k"), []byte("newer"), 200, 0))

	err := ps.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("k"), Value: []byte("raft")},
	}, nil, 100, 300, 42)
	require.ErrorIs(t, err, ErrWriteConflict)

	got, present, idxErr := ps.LastAppliedIndex()
	require.NoError(t, idxErr)
	require.False(t, present)
	require.Equal(t, uint64(0), got)
}

// TestApplyMutationsRaftAt_ZeroIndexLeavesMetaKey covers the
// appliedIndex==0 escape hatch — callers without a raft entry index
// (test fakes, legacy ApplyMutationsRaft) MUST NOT bump the meta key.
func TestApplyMutationsRaftAt_ZeroIndexLeavesMetaKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	// Seed metaAppliedIndex via SetDurableAppliedIndex.
	const seeded uint64 = 7
	require.NoError(t, ps.SetDurableAppliedIndex(seeded))

	muts := []*KVPairMutation{{Op: OpTypePut, Key: []byte("k1"), Value: []byte("v1")}}
	// appliedIndex=0 → leaf must NOT touch metaAppliedIndex.
	require.NoError(t, ps.ApplyMutationsRaftAt(ctx, muts, nil, 100, 100, 0))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, seeded, got, "appliedIndex=0 must leave the meta key at its previous value")
}

// DEL_PREFIX must advance LastAppliedIndex even when it bypasses
// applyMutationsWithOpts and writes its own batch.
func TestDeletePrefixAtRaftAt_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	// Pre-populate so the DEL_PREFIX actually iterates over something.
	const seedTS uint64 = 50
	require.NoError(t, ps.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("p/k1"), Value: []byte("v")},
		{Op: OpTypePut, Key: []byte("p/k2"), Value: []byte("v")},
	}, nil, seedTS, seedTS))

	const entryIdx uint64 = 99
	require.NoError(t, ps.DeletePrefixAtRaftAt(ctx, []byte("p/"), nil, 200, entryIdx))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "DeletePrefixAtRaftAt must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)
}

func TestDeletePrefixesAtRaftAt_BundlesMetaAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const seedTS uint64 = 50
	require.NoError(t, ps.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("p/k1"), Value: []byte("v")},
		{Op: OpTypePut, Key: []byte("q/drop"), Value: []byte("v")},
		{Op: OpTypePut, Key: []byte("q/keep"), Value: []byte("v")},
	}, nil, seedTS, seedTS))

	const entryIdx uint64 = 100
	require.NoError(t, ps.DeletePrefixesAtRaftAt(ctx, []PrefixDelete{
		{Prefix: []byte("p/")},
		{Prefix: []byte("q/"), ExcludePrefix: []byte("q/keep")},
	}, 200, entryIdx))

	_, err := ps.GetAt(ctx, []byte("p/k1"), 250)
	require.ErrorIs(t, err, ErrKeyNotFound)
	_, err = ps.GetAt(ctx, []byte("q/drop"), 250)
	require.ErrorIs(t, err, ErrKeyNotFound)
	gotVal, err := ps.GetAt(ctx, []byte("q/keep"), 250)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), gotVal)

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "DeletePrefixesAtRaftAt must persist metaAppliedIndex")
	require.Equal(t, entryIdx, got)
}

// TestSetDurableAppliedIndex_UsesPebbleSync exercises the
// nosync-mode independence claim — even when ELASTICKV_FSM_SYNC_MODE
// is nosync, the checkpoint must use pebble.Sync. We can't directly
// observe the sync option from a black-box test, so we settle for
// "the value persists across a store close + reopen". A NoSync write
// would not necessarily survive (Pebble's WAL flush is opportunistic),
// so a deterministic round-trip after Close()+Open() is a useful
// regression guard for the sync-mode flip.
func TestSetDurableAppliedIndex_UsesPebbleSync(t *testing.T) {
	t.Setenv("ELASTICKV_FSM_SYNC_MODE", "nosync")
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)

	ps := pebbleStoreApplied(t, st)
	const idx uint64 = 12345
	require.NoError(t, ps.SetDurableAppliedIndex(idx))
	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })

	got, present, err := pebbleStoreApplied(t, reopened).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present, "after Close+Open metaAppliedIndex must persist (pebble.Sync forced regardless of nosync)")
	require.Equal(t, idx, got)
}

func TestRaftApplyMetaWriteOptsSyncsAppliedIndex(t *testing.T) {
	t.Parallel()
	require.Same(t, pebble.Sync, raftApplyMetaWriteOpts(true, pebble.NoSync))
	require.Same(t, pebble.NoSync, raftApplyMetaWriteOpts(false, pebble.NoSync))
}

// TestSetDurableAppliedIndex_Monotonic guards the round-2 fix for
// codex P2: a background snapshot persist (which is what
// SetDurableAppliedIndex services) MUST NOT rewind metaAppliedIndex
// when a concurrent ApplyMutationsRaftAt has already advanced it
// past the snapshot's index.
//
// The test mirrors the production race in single-threaded form:
//  1. ApplyMutationsRaftAt(... appliedIndex=N+k) — meta key = N+k
//  2. SetDurableAppliedIndex(N) — must NO-OP (N < N+k)
//
// After step 2, LastAppliedIndex must still report N+k.
func TestSetDurableAppliedIndex_Monotonic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	const (
		applied uint64 = 250 // simulated ApplyMutationsRaftAt index
		snapIdx uint64 = 100 // simulated older background snapshot persist
	)
	require.Less(t, snapIdx, applied,
		"test invariant: snapshot index must be older than the applied index for the race to matter")

	// Step 1: ApplyMutationsRaftAt advances metaAppliedIndex to N+k.
	muts := []*KVPairMutation{{Op: OpTypePut, Key: []byte("k"), Value: []byte("v")}}
	require.NoError(t, ps.ApplyMutationsRaftAt(ctx, muts, nil, 100, 100, applied))

	// Step 2: background SetDurableAppliedIndex(snapIdx) — the per-Apply
	// path has already moved past, so this MUST no-op.
	require.NoError(t, ps.SetDurableAppliedIndex(snapIdx))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, applied, got,
		"SetDurableAppliedIndex MUST NOT rewind metaAppliedIndex below the per-Apply value")
}

// TestSetDurableAppliedIndex_AdvancesOnlyForward complements the
// monotonic test by exercising the inverse case: the snapshot persist
// runs first (no prior apply), then a strictly-greater index lands.
// The forward write MUST take effect.
func TestSetDurableAppliedIndex_AdvancesOnlyForward(t *testing.T) {
	t.Parallel()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	require.NoError(t, ps.SetDurableAppliedIndex(50))
	require.NoError(t, ps.SetDurableAppliedIndex(100)) // strictly greater → advances
	require.NoError(t, ps.SetDurableAppliedIndex(75))  // strictly less → no-op
	require.NoError(t, ps.SetDurableAppliedIndex(100)) // equal → no-op

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, uint64(100), got,
		"SetDurableAppliedIndex must advance strictly-greater values and no-op on equal/lesser")
}

// TestLastAppliedIndex_CorruptValue exercises the "len(val) <
// timestampSize" fallback — a truncated meta key surfaces as missing
// (NOT as an error) so the caller falls back to full restore rather
// than crashing the cold start.
func TestLastAppliedIndex_CorruptValue(t *testing.T) {
	t.Parallel()
	st := newApplyIndexPebbleStore(t)
	ps := pebbleStoreApplied(t, st)

	// Write a too-short payload directly under the meta key to simulate
	// a partial write. Use s.db.Set so we bypass setPebbleUint64InBatch.
	require.NoError(t, ps.db.Set(pebbleMemComparableKeys.meta(metaAppliedIndexBytes), []byte{0x01, 0x02}, pebble.Sync))

	got, present, err := ps.LastAppliedIndex()
	require.NoError(t, err, "corrupt value must NOT propagate as an error")
	require.False(t, present, "truncated meta key must collapse to missing")
	require.Equal(t, uint64(0), got)
}

func TestProbePebbleAppliedIndex(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "fsm.db")
	_, err := ProbePebbleAppliedIndex(dir)
	require.Error(t, err)
	require.NoDirExists(t, dir)

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	have, err := ProbePebbleAppliedIndex(dir)
	require.NoError(t, err)
	require.Zero(t, have)

	st, err = NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, pebbleStoreApplied(t, st).SetDurableAppliedIndex(73))
	require.NoError(t, st.Close())
	have, err = ProbePebbleAppliedIndex(dir)
	require.NoError(t, err)
	require.EqualValues(t, 73, have)

	backup := dir + "-restore-backup-pending-test"
	require.NoError(t, os.Mkdir(backup, 0o700))
	have, err = ProbePebbleAppliedIndex(dir)
	require.NoError(t, err)
	require.Zero(t, have, "the live database can still be replaced on open")
	require.DirExists(t, backup)
	require.DirExists(t, dir)
}
