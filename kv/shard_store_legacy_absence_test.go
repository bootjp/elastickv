package kv

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/bootjp/elastickv/store/storetest"
	"github.com/stretchr/testify/require"
)

func TestLegacyPhysicalRowsAbsentAtSnapshot(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			var st store.MVCCStore
			if backend == "pebble" {
				st = storetest.NewPebble(t)
			} else {
				st = store.NewMVCCStore()
				t.Cleanup(func() { require.NoError(t, st.Close()) })
			}
			ctx := t.Context()
			start, end := []byte("k"), []byte("l")
			require.NoError(t, st.PutAt(ctx, end, []byte("outside"), 1, 0))
			require.NoError(t, st.PutAt(ctx, start, []byte("future"), 10, 0))
			require.True(t, legacyPhysicalRowsAbsent(ctx, st, start, end, 5))
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, start, end, 10))
			require.NoError(t, st.PutAt(ctx, txnLockKey(start), []byte("lock"), 3, 0))
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, start, end, 5))

			key := []byte("m")
			require.NoError(t, st.PutAt(ctx, txnIntentKey(key), []byte("intent"), 4, 0))
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, key, nextScanCursor(key), 5))

			require.NoError(t, st.DeleteAt(ctx, []byte("n"), 4))
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, []byte("n"), []byte("o"), 5))

			require.NoError(t, st.PutAt(ctx, []byte("p"), make([]byte, legacyAbsenceScanBudget+1), 10, 0))
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, []byte("p"), []byte("q"), 5), "budget exhaustion cannot prove absence")

			retention, ok := st.(store.RetentionController)
			require.True(t, ok)
			retention.SetMinRetainedTS(6)
			require.False(t, legacyPhysicalRowsAbsent(ctx, st, []byte("o"), []byte("p"), 5))
		})
	}
}

func TestCompletedLegacySourceProofRejectsAbandonedTargets(t *testing.T) {
	owner := distribution.Route{RouteID: 3, GroupID: 2, Start: []byte("m"), MinWriteTSExclusive: 12}
	clear := store.MigrationOwnershipReceipt{Operation: store.MigrationOwnershipClear}
	proof := migrationAdmissionProof{MigrationOwnershipState: store.MigrationOwnershipState{
		Role: store.MigrationNonOwner, LocalGroupID: 1, OwnerGroupID: 2, RouteID: 3,
		RouteStart: owner.Start, MinWriteTSExclusive: 12,
		Receipts: []store.MigrationOwnershipReceipt{clear},
	}}
	require.False(t, completedLegacySourceProof(proof, 1, owner))
	acquire := store.MigrationOwnershipReceipt{Operation: store.MigrationOwnershipAcquire, Staged: true}
	proof.Receipts = []store.MigrationOwnershipReceipt{acquire, clear}
	require.False(t, completedLegacySourceProof(proof, 1, owner))
	proof.Receipts[0].Staged = false
	require.True(t, completedLegacySourceProof(proof, 1, owner))
	owner.MinWriteTSExclusive++
	require.False(t, completedLegacySourceProof(proof, 1, owner))
}

func TestLegacyReadinessBlocksOverlappingJobs(t *testing.T) {
	states := []store.TargetStagedReadinessState{
		{MigrationJobID: 7, RouteStart: []byte("m"), RouteEnd: []byte("t")},
		{MigrationJobID: 8, RouteStart: []byte("z"), Armed: true, SourceReadFence: true},
	}
	require.False(t, legacyReadinessIntersects(states, []byte("a"), []byte("m")))
	require.True(t, legacyReadinessIntersects(states, []byte("o"), []byte("p")))
	require.True(t, legacyReadinessIntersects(states, []byte("z"), nextScanCursor([]byte("z"))))
}
