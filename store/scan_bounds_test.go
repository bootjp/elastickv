package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMVCCStore_ScanAt_ExclusiveEndBound verifies that ScanAt uses [start, end)
// semantics: a key exactly equal to end should NOT be returned.
func TestMVCCStore_ScanAt_ExclusiveEndBound(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		ctx := context.Background()
		st := newStore(t)

		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("va"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("vb"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("c"), []byte("vc"), 10, 0))

		// end="b" → should return only "a" (exclusive end)
		kvs, err := st.ScanAt(ctx, []byte("a"), []byte("b"), 10, 10)
		require.NoError(t, err)
		require.Len(t, kvs, 1)
		assert.Equal(t, []byte("a"), kvs[0].Key)
	})
}

// TestMVCCStore_ScanAt_EndEqualsLastKey verifies that when end equals the last
// data key, that key is excluded.
func TestMVCCStore_ScanAt_EndEqualsLastKey(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		ctx := context.Background()
		st := newStore(t)

		require.NoError(t, st.PutAt(ctx, []byte("x"), []byte("vx"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("y"), []byte("vy"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("z"), []byte("vz"), 10, 0))

		// end="z" → should return "x" and "y"
		kvs, err := st.ScanAt(ctx, []byte("x"), []byte("z"), 10, 10)
		require.NoError(t, err)
		require.Len(t, kvs, 2)
		assert.Equal(t, []byte("x"), kvs[0].Key)
		assert.Equal(t, []byte("y"), kvs[1].Key)
	})
}

// TestMVCCStore_ScanAt_NilEnd returns all keys from start.
func TestMVCCStore_ScanAt_NilEnd(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		ctx := context.Background()
		st := newStore(t)

		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("va"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("z"), []byte("vz"), 10, 0))

		kvs, err := st.ScanAt(ctx, []byte("a"), nil, 10, 10)
		require.NoError(t, err)
		require.Len(t, kvs, 2)
	})
}

func TestMVCCStore_ScanAtContextCanceled(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		st := newStore(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := st.ScanAt(ctx, []byte("a"), nil, 10, 10)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestPebblePhysicalLimitScanFormatParity(t *testing.T) {
	t.Parallel()
	for _, format := range []struct {
		name string
		keys pebbleKeyFormat
	}{
		{"v1", pebbleLegacyKeys},
		{"v2", pebbleMemComparableKeys},
	} {
		t.Run(format.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, format.keys)
			ctx := t.Context()
			for _, key := range []string{"a", "a\x00", "a\x00\x00", "a\x00\xff", "b"} {
				require.NoError(t, s.PutAt(ctx, []byte(key), []byte(key), 10, 0))
			}
			require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("future"), 30, 0))
			require.NoError(t, s.DeleteAt(ctx, []byte("a\x00\x00"), 15))
			require.NoError(t, s.PutAt(ctx, []byte("a\x00\x80"), []byte("future only"), 30, 0))

			for _, tc := range []struct {
				name            string
				reverse         bool
				start, end      string
				visible, budget int
				keys            []string
				limited         bool
			}{
				{name: "forward ordered prefix", start: "a", end: "b", visible: 1, budget: 1, keys: []string{"a"}},
				{name: "forward skips invisible keys within budget", start: "a", end: "b", visible: 3, budget: 4, keys: []string{"a", "a\x00"}, limited: true},
				{name: "reverse ordered prefixes", reverse: true, start: "a", end: "b", visible: 4, budget: 4, keys: []string{"a\x00\xff", "a\x00"}, limited: true},
				{name: "reverse future key consumes budget", reverse: true, start: "a", end: "a\x00\x81", visible: 1, budget: 1, limited: true},
				{name: "reverse recovers prefix below exclusive end", reverse: true, start: "a\x00", end: "a\x00\x00", visible: 2, budget: 1, keys: []string{"a\x00"}},
				{name: "reverse exact budget at lower bound", reverse: true, start: "a\x00", end: "b", visible: 3, budget: 4, keys: []string{"a\x00\xff", "a\x00"}},
				{name: "equal bounds", reverse: true, start: "a\x00", end: "a\x00", visible: 1, budget: 1},
				{name: "inverted bounds", start: "b", end: "a", visible: 1, budget: 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					scan := s.ScanAtPhysicalLimit
					if tc.reverse {
						scan = s.ReverseScanAtPhysicalLimit
					}
					rows, limited, err := scan(ctx, []byte(tc.start), []byte(tc.end), tc.visible, tc.budget, 20)
					require.NoError(t, err)
					require.Equal(t, tc.limited, limited)
					want := make([]*KVPair, 0, len(tc.keys))
					for _, key := range tc.keys {
						want = append(want, &KVPair{Key: []byte(key), Value: []byte(key)})
					}
					require.Equal(t, want, rows)
				})
			}
		})
	}
}

func TestPebblePhysicalLimitScanReadsStagedWrites(t *testing.T) {
	t.Parallel()
	for _, format := range []struct {
		name string
		keys pebbleKeyFormat
	}{
		{"v1", pebbleLegacyKeys},
		{"v2", pebbleMemComparableKeys},
	} {
		t.Run(format.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, format.keys)
			ctx := t.Context()
			prefix, end := []byte("a"), []byte("a\x00")
			require.NoError(t, s.PutAt(ctx, prefix, []byte("old"), 10, 0))

			const index, commitTS = 1, 20
			require.NoError(t, s.ApplyRaftEntry(ctx, index, func(scoped context.Context) error {
				mutations := []*KVPairMutation{
					{Key: prefix, Value: []byte("staged"), Op: OpTypePut},
					{Key: end, Value: []byte("excluded"), Op: OpTypePut},
				}
				require.NoError(t, s.ApplyMutationsRaftAt(scoped, mutations, nil, 10, commitTS, index))
				rows, limited, err := s.ReverseScanAtPhysicalLimit(scoped, prefix, end, 2, 1, commitTS)
				require.NoError(t, err)
				require.False(t, limited)
				require.Equal(t, []*KVPair{{Key: prefix, Value: []byte("staged")}}, rows)
				return nil
			}))
		})
	}
}

func TestPebblePhysicalLimitScanAcrossInvisibleKeys(t *testing.T) {
	t.Parallel()
	const invisiblePerSide = 75
	for _, format := range []struct {
		name string
		keys pebbleKeyFormat
	}{
		{"v1", pebbleLegacyKeys},
		{"v2", pebbleMemComparableKeys},
	} {
		t.Run(format.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, format.keys)
			ctx := t.Context()
			key := []byte{'a', invisiblePerSide}
			for i := range 2*invisiblePerSide + 1 {
				if i == invisiblePerSide {
					require.NoError(t, s.PutAt(ctx, key, key, 10, 0))
				} else {
					require.NoError(t, s.PutAt(ctx, []byte{'a', byte(i)}, []byte("future"), 30, 0))
				}
			}
			require.NoError(t, s.PutAt(ctx, []byte{'a', 0}, []byte("expired"), 10, 20))
			for _, scan := range []func(context.Context, []byte, []byte, int, int, uint64) ([]*KVPair, bool, error){
				s.ScanAtPhysicalLimit, s.ReverseScanAtPhysicalLimit,
			} {
				rows, limited, err := scan(ctx, []byte("a"), []byte("b"), 1, invisiblePerSide, 20)
				require.NoError(t, err)
				require.True(t, limited)
				require.Empty(t, rows)

				rows, limited, err = scan(ctx, []byte("a"), []byte("b"), 1, invisiblePerSide+1, 20)
				require.NoError(t, err)
				require.False(t, limited)
				require.Equal(t, []*KVPair{{Key: key, Value: key}}, rows)
			}
		})
	}
}
