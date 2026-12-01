package kv

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func scanTestKeys(rows []*store.KVPair, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	keys := make([]string, len(rows))
	for i, row := range rows {
		keys[i] = string(row.Key)
	}
	return keys, nil
}

func TestShardStoreScanLargeLimit(t *testing.T) {
	t.Parallel()

	st := newTwoRouteShardStoreForScanTest()
	for _, key := range []string{"a", "b", "m", "n"} {
		require.NoError(t, st.PutAt(t.Context(), []byte(key), []byte(key), 1, 0))
	}

	for _, tc := range []struct {
		name    string
		reverse bool
		start   string
		end     string
		limit   int
		want    []string
	}{
		{name: "forward unbounded", start: "a", end: "z", limit: math.MaxInt, want: []string{"a", "b", "m", "n"}},
		{name: "reverse unbounded", reverse: true, start: "a", end: "z", limit: math.MaxInt, want: []string{"n", "m", "b", "a"}},
		{name: "forward empty", start: "x", end: "z", limit: math.MaxInt},
		{name: "reverse empty", reverse: true, start: "x", end: "z", limit: math.MaxInt},
		{name: "forward page boundary", start: "a", end: "z", limit: 2, want: []string{"a", "b"}},
		{name: "reverse page boundary", reverse: true, start: "a", end: "z", limit: 2, want: []string{"n", "m"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var keys []string
			var err error
			if tc.reverse {
				keys, err = scanTestKeys(st.ReverseScanAt(t.Context(), []byte(tc.start), []byte(tc.end), tc.limit, ^uint64(0)))
			} else {
				keys, err = scanTestKeys(st.ScanAt(t.Context(), []byte(tc.start), []byte(tc.end), tc.limit, ^uint64(0)))
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, keys)
		})
	}
}

func TestShardStoreScanKeysLargeLimit(t *testing.T) {
	t.Parallel()

	st := newTwoRouteShardStoreForScanTest()
	for _, key := range []string{"a", "b", "m", "n"} {
		require.NoError(t, st.PutAt(t.Context(), []byte(key), []byte(key), 1, 0))
	}

	keys, err := st.ScanKeysAt(t.Context(), []byte("a"), []byte("z"), math.MaxInt, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "m", "n"}, byteKeysToStrings(keys))
}

func byteKeysToStrings(keys [][]byte) []string {
	if len(keys) == 0 {
		return nil
	}
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = string(key)
	}
	return out
}

func TestShardStoreScanInitialCapacityDoesNotLimitResults(t *testing.T) {
	t.Parallel()

	st := newTwoRouteShardStoreForScanTest()
	want := make([]string, scanResultInitialCapacityLimit+1)
	for i := range want {
		want[i] = fmt.Sprintf("k%04d", i)
		require.NoError(t, st.PutAt(t.Context(), []byte(want[i]), []byte("v"), 1, 0))
	}
	wantReverse := slices.Clone(want)
	slices.Reverse(wantReverse)

	for _, limit := range []int{-1, 0, 1, scanResultInitialCapacityLimit, scanResultInitialCapacityLimit + 1, math.MaxInt} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			count := min(max(limit, 0), len(want))
			var wantForward, wantBackward []string
			if count > 0 {
				wantForward = want[:count]
				wantBackward = wantReverse[:count]
			}
			forward, err := scanTestKeys(st.ScanAt(t.Context(), []byte("k"), []byte("l"), limit, ^uint64(0)))
			require.NoError(t, err)
			require.Equal(t, wantForward, forward)
			backward, err := scanTestKeys(st.ReverseScanAt(t.Context(), []byte("k"), []byte("l"), limit, ^uint64(0)))
			require.NoError(t, err)
			require.Equal(t, wantBackward, backward)
			keys, err := st.ScanKeysAt(t.Context(), []byte("k"), []byte("l"), limit, ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, wantForward, byteKeysToStrings(keys))
		})
	}
}

func TestShardStoreStagedVisibilityScanLargeLimit(t *testing.T) {
	t.Parallel()

	st, group := newStagedVisibilityShardStore(t)
	require.NoError(t, group.Store.PutAt(t.Context(), []byte("b"), []byte("live"), 10, 0))
	require.NoError(t, group.Store.PutAt(t.Context(), distribution.MigrationStagedDataKey(9, []byte("c")), []byte("staged"), 20, 0))

	for _, tc := range []struct {
		name    string
		reverse bool
		limit   int
		want    []string
	}{
		{name: "forward unbounded", limit: math.MaxInt, want: []string{"b", "c"}},
		{name: "reverse unbounded", reverse: true, limit: math.MaxInt, want: []string{"c", "b"}},
		{name: "forward boundary", limit: 1, want: []string{"b"}},
		{name: "reverse boundary", reverse: true, limit: 1, want: []string{"c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var keys []string
			var err error
			if tc.reverse {
				keys, err = scanTestKeys(st.ReverseScanAt(t.Context(), []byte("a"), []byte("z"), tc.limit, 25))
			} else {
				keys, err = scanTestKeys(st.ScanAt(t.Context(), []byte("a"), []byte("z"), tc.limit, 25))
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, keys)
		})
	}
}
