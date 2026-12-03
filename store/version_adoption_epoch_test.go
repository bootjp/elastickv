package store

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func adoptionEpochForTest(t *testing.T, st MVCCStore) uint64 {
	t.Helper()
	metadata, ok := st.(RaftControlMetadataStore)
	require.True(t, ok)
	data, err := metadata.ReadRaftControlMetadata(t.Context(), []byte(versionAdoptionMetadataKey))
	require.NoError(t, err)
	epoch, err := decodeVersionAdoptionEpoch(data)
	require.NoError(t, err)
	return epoch
}

func TestVersionAdoptionActivationAndRetirementAreAtomic(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		activateVersionAdoptionForTest(t, st)
		require.Equal(t, uint64(1), adoptionEpochForTest(t, st))
		rejected := errors.New("abort the entry")
		err := raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
			if err := retirementStoreForTest(t, st).StageVersionRetirement(ctx, retirementTestRecord()); err != nil {
				return err
			}
			return rejected
		})
		require.ErrorIs(t, err, rejected)
		require.Equal(t, uint64(1), adoptionEpochForTest(t, st))
		applyRetirementForTest(t, st, 2)
		require.Equal(t, uint64(2), adoptionEpochForTest(t, st))
		applyRetirementForTest(t, st, 3)
		require.Equal(t, uint64(2), adoptionEpochForTest(t, st), "same immutable retirement must reuse its epoch")
		stageAdoptionRowsForTest(t, st, 8, 4)
		adoptRowsForTest(t, st, 8, 5)
		require.Equal(t, uint64(3), adoptionEpochForTest(t, st))
		opts := adoptionPromotionForTest(8, 5)
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		_, err = promoter.PromoteVersions(t.Context(), opts)
		require.NoError(t, err)
		require.Equal(t, uint64(3), adoptionEpochForTest(t, st), "replaying a durable index must not allocate again")
	})
}

func TestVersionAdoptionEpochIsCommandBasedAndBounded(t *testing.T) {
	state := versionRetirementState{adoptionEpoch: 7}
	for _, pairs := range [][]promotedVersion{nil, {{target: MVCCVersion{Key: []byte("n"), CommitTS: 10}}}} {
		_, epoch, err := state.planVersionAdoptions(PromoteVersionsOptions{AppliedIndex: 2}, pairs)
		require.NoError(t, err)
		require.Equal(t, uint64(8), epoch, "local retention cannot change the replicated epoch count")
	}
	_, err := nextVersionAdoptionEpoch(^uint64(0))
	require.ErrorIs(t, err, ErrValueTooLarge)
	_, err = nextVersionAdoptionEpoch(0)
	require.Error(t, err)
	for _, data := range [][]byte{{1}, encodeVersionAdoptionEpoch(0), append(encodeVersionAdoptionEpoch(1), 0)} {
		_, err := decodeVersionAdoptionEpoch(data)
		require.Error(t, err)
	}
	_, err = snapshotVersionAdoptionEpoch(mvccSnapshotVersionV8, map[string][]byte{versionAdoptionMetadataKey: encodeVersionAdoptionEpoch(1)})
	require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
	_, err = snapshotVersionAdoptionEpoch(mvccSnapshotVersionV9, nil)
	require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
}
