package store

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrationClearReceiptDoesNotDistinguishSourceRemovalFromTargetAbandonment(t *testing.T) {
	// The pre-existing on-disk receipt is also produced by an abandoned target.
	// A future source-only operation needs evidence in addition to this receipt.
	forEachMVCCStore(t, testNonOwnerClearReceipts)
}

func testNonOwnerClearReceipts(t *testing.T, newStore func(*testing.T) MVCCStore) {
	t.Helper()
	var cleared [2]MigrationOwnershipState
	for i, source := range []bool{true, false} {
		st := newStore(t)
		ctx := t.Context()
		writer, ok := st.(MigrationTargetReadinessRaftWriter)
		require.True(t, ok)
		require.NoError(t, writer.ApplyTargetStagedReadinessAt(ctx, TargetStagedReadinessState{
			JobID: 7, MigrationJobID: 7, Armed: true, SourceWriteFence: source, SourceReadFence: source,
			RouteStart: []byte("a"), RouteEnd: []byte("z"), ExpectedCutoverVersion: 10,
			MinWriteTSExclusive: 100, RetentionPinTS: 1,
		}, 8))
		ownership := MigrationOwnershipState{Generation: "0123456789abcdef0123456789abcdef",
			JobID: 7, LocalGroupID: 1, OwnerGroupID: 2, CatalogVersion: 10, ConfigurationIndex: 3,
			RouteStart: []byte("a"), RouteEnd: []byte("z"), RouteID: 3, ParentRouteID: 1, Role: MigrationNonOwner,
			WriteFloorKnown: true, MinWriteTSExclusive: 100, DescriptorHash: bytes.Repeat([]byte{1}, 32)}
		proofs := ownershipStore(t, st)
		require.NoError(t, proofs.ClearMigrationStateWithOwnership(ctx, ownership, 9))
		view, err := proofs.MigrationServingState(ctx)
		require.NoError(t, err)
		require.Len(t, view.Ownership, 1)
		require.Empty(t, view.Readiness)
		require.True(t, MigrationOwnershipEvidenceValid(view.Ownership[0]))
		cleared[i] = view.Ownership[0]
	}
	require.Equal(t, cleared[0], cleared[1])
}
