package store

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadByteBudget(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"memory", "pebble", "encrypted"} {
		t.Run(backend, func(t *testing.T) {
			var st MVCCStore
			switch backend {
			case "memory":
				st = NewMVCCStore()
				t.Cleanup(func() { require.NoError(t, st.Close()) })
			case "pebble":
				var err error
				st, err = NewPebbleStore(t.TempDir())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, st.Close()) })
			case "encrypted":
				st = newEncryptedStoreFixture(t, 42).mvcc
			default:
				t.Fatal("unexpected backend", backend)
			}
			value := bytes.Repeat([]byte("abcd"), 4096)
			a, b := []byte("a"), []byte("b")
			for _, key := range [][]byte{a, b} {
				require.NoError(t, st.PutAt(t.Context(), key, value, 1, 0))
			}
			const budget = 24 << 10
			ctx := WithReadByteBudget(t.Context(), budget)
			got, err := st.GetAt(ctx, a, 1)
			require.NoError(t, err)
			require.Equal(t, value, got)
			require.LessOrEqual(t, ReadBudgetFromContext(ctx).Remaining(), budget-len(value))
			got, err = st.GetAt(ctx, b, 1)
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Nil(t, got)
			rows, err := st.ScanAt(WithReadByteBudget(t.Context(), budget), a, nil, 2, 1)
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Empty(t, rows)
			rows, err = st.ReverseScanAt(WithReadByteBudget(t.Context(), budget), a, nil, 2, 1)
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Empty(t, rows)
			keys, err := st.ScanKeysAt(WithReadByteBudget(t.Context(), 1), a, nil, 2, 1)
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Empty(t, keys)
			reverse, ok := st.(ReverseKeyRowScanner)
			require.True(t, ok)
			rows, err = reverse.ReverseScanKeyRowsAt(WithReadByteBudget(t.Context(), 1), a, nil, 2, 1)
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Empty(t, rows)
			exported, err := st.ExportVersions(WithReadByteBudget(t.Context(), budget), ExportVersionsOptions{
				StartKey: a, MaxVersions: 2, ReadTS: 1,
			})
			require.ErrorIs(t, err, ErrReadBudgetExceeded)
			require.Empty(t, exported.Versions)
			rows, err = st.ScanAt(t.Context(), a, nil, 2, 1)
			require.NoError(t, err)
			require.Len(t, rows, 2)
			require.Equal(t, value, rows[1].Value)
		})
	}
}
