package store

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMemoryScanViewReleasesAfterCallbackError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("first"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("second"), 10, 0))
	provider, ok := st.(ScanViewProvider)
	require.True(t, ok)

	callbackErr := errors.New("stop scan")
	err := provider.WithScanView(ctx, func(view ScanView) error {
		keys, err := view.ScanKeysAt(ctx, []byte("a"), []byte("c"), 10, 10)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, keys)
		rows, err := view.ScanReverseAt(ctx, []byte("a"), []byte("c"), 10, 10, true)
		require.NoError(t, err)
		require.Equal(t, []*KVPair{{Key: []byte("b")}, {Key: []byte("a")}}, rows)
		return callbackErr
	})
	require.ErrorIs(t, err, callbackErr)
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("replaced"), 20, 0))
}

func TestPebbleScanViewExportsOriginalVersions(t *testing.T) {
	t.Parallel()
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		s := openTestMemComparableStore(t, format)
		ctx := t.Context()
		key := []byte("a")
		require.NoError(t, s.PutAt(ctx, key, []byte("first"), 10, 0))
		opts := ExportVersionsOptions{StartKey: key, EndKey: []byte("b"), MaxVersions: 2, MaxCommitTSInclusive: 30}
		write := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			select {
			case <-write:
				done <- s.PutAt(ctx, key, []byte("second"), 20, 0)
			case <-ctx.Done():
			}
		}()
		err := s.WithScanView(ctx, func(view ScanView) error {
			close(write)
			require.NoError(t, <-done)
			result, err := view.ExportVersions(ctx, opts)
			require.NoError(t, err)
			require.Len(t, result.Versions, 1)
			require.Equal(t, []byte("first"), result.Versions[0].Value)
			return nil
		})
		require.NoError(t, err)
		current, err := s.ExportVersions(ctx, opts)
		require.NoError(t, err)
		require.Len(t, current.Versions, 2)
	}
}
