package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type forwardOnlyScanStore struct {
	*requestReadTestStore
}

func (s forwardOnlyScanStore) ScanAtPhysicalLimit(context.Context, []byte, []byte, int, int, uint64) ([]*store.KVPair, bool, error) {
	return nil, true, store.ErrNotSupported
}

func TestPhysicalLimitRequiresBothDirections(t *testing.T) {
	t.Parallel()
	base, _ := requestReadFixture(t)
	partial := forwardOnlyScanStore{base}
	ctx := t.Context()
	start, end := []byte("a"), []byte("z")
	require.NoError(t, partial.PutAt(ctx, []byte("other"), []byte("2"), 5, 0))
	require.False(t, legacyPhysicalRowsAbsent(ctx, partial, start, end, 1))
	request := NewReadRequest(ctx, nil, partial, nil)
	defer request.Close()
	snapshot, err := request.Latest(request.Context(), "partial")
	require.NoError(t, err)
	local := NewLeaderRoutedStore(partial, nil)
	for _, reverse := range []bool{false, true} {
		_, _, err = request.ScanPhysical(request.Context(), snapshot, start, end, 1, 2, reverse)
		require.ErrorContains(t, err, "snapshot store does not support physical-limit scans")
		require.False(t, local.AllowExactScanFallbackAfterPhysicalLimit(ctx, start, end, 1, 2, 42, reverse))
		rows, limited, readErr := local.scanAtPhysicalLimit(ctx, start, end, 1, 2, 42, reverse)
		require.NoError(t, readErr)
		require.False(t, limited)
		require.Len(t, rows, 1)
		want := "key"
		if reverse {
			want = "other"
		}
		require.Equal(t, want, string(rows[0].Key))
	}
}

type physicalFenceCoordinator struct {
	*stubLeaderCoordinator
}

func (physicalFenceCoordinator) LinearizableReadForKey(context.Context, []byte) (uint64, error) {
	return 7, nil
}

func TestPhysicalLimitPreservesFenceBudgetsAndDirection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	for _, key := range []string{"a", "b", "c", "d"} {
		require.NoError(t, base.PutAt(ctx, []byte(key), []byte(key), 1, 0))
	}
	for _, key := range []string{"a", "d"} {
		require.NoError(t, base.DeleteAt(ctx, []byte(key), 7))
	}
	local := NewLeaderRoutedStore(base, physicalFenceCoordinator{&stubLeaderCoordinator{isLeader: true}})
	remote := NewLeaderRoutedStore(base, &stubLeaderCoordinator{isLeader: false})
	start, end := []byte("a"), []byte("e")
	for _, reverse := range []bool{false, true} {
		rows, limited, err := local.scanAtPhysicalLimit(ctx, start, end, 2, 1, 1, reverse)
		require.NoError(t, err)
		require.Empty(t, rows)
		require.True(t, limited)
		require.True(t, local.AllowExactScanFallbackAfterPhysicalLimit(ctx, start, end, 2, 1, 1, reverse))

		rows, limited, err = local.scanAtPhysicalLimit(ctx, start, end, 1, 3, 1, reverse)
		require.NoError(t, err)
		require.False(t, limited)
		require.Len(t, rows, 1)
		want := "b"
		if reverse {
			want = "c"
		}
		require.Equal(t, want, string(rows[0].Key))

		rows, limited, err = remote.scanAtPhysicalLimit(ctx, start, end, 1, 3, 1, reverse)
		require.NoError(t, err)
		require.Nil(t, rows)
		require.True(t, limited)
		require.False(t, remote.AllowExactScanFallbackAfterPhysicalLimit(ctx, start, end, 1, 3, 1, reverse))
	}
}
