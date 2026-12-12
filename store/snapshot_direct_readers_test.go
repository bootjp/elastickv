package store

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
)

func TestSnapshotFinalizationFencesHistoryAndCleanupReaders(t *testing.T) {
	ctx := t.Context()
	key := []byte("key")
	value := []byte("selected")
	source := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, source.PutAt(ctx, key, value, 2, 0))
	hold := prepareTestHistoryHoldRange(t, source, key, PrefixScanEnd(key))
	hold.Floor = 2
	index := hold.PrepareIndex + 1
	_, err := source.ApplyMVCCHistoryHold(ctx, index, hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	image, snap := snapshotBytesForTest(t, source)
	require.NoError(t, snap.Close())

	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	err = target.RestoreRaftSnapshotCandidateTailChecked(bytes.NewReader(image), index, index, []byte("selected"),
		func(MVCCStore) error { return nil }, func() error { return nil }, encryption.SnapshotCheckpoint{},
		retirementTestCompiler, func(SnapshotGenerationReader) error {
			// The public handle stays fenced until this callback returns.
			t.Run("history hold", func(t *testing.T) {
				require.NotPanics(t, func() {
					got, report, found, err := target.ReadMVCCHistoryHold(t.Context())
					require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
					require.Empty(t, got)
					require.Empty(t, report)
					require.False(t, found)
				})
			})
			t.Run("exact transaction cleanup record", func(t *testing.T) {
				require.NotPanics(t, func() {
					got, version, err := target.ExactTxnCleanupRecord(t.Context(), key)
					require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
					require.Nil(t, got)
					require.Zero(t, version)
				})
			})
			return nil
		})
	require.NoError(t, err)

	gotHold, report, found, err := target.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, hold, gotHold)
	require.Equal(t, MVCCHistoryWatermarks{Committed: hold.Floor}, report)
	gotValue, version, err := target.ExactTxnCleanupRecord(ctx, key)
	require.NoError(t, err)
	require.Equal(t, value, gotValue)
	require.Equal(t, hold.Floor, version)
}
