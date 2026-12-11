package store

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkPebbleEmptyTransactionDrain(b *testing.B) {
	b.Setenv(fsmSyncModeEnv, fsmSyncModeNoSync)
	st, err := NewPebbleStore(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, st.Close()) })
	start, end := []byte("!txn|lock|"), []byte("!txn|lock}")
	applier, ok := st.(*pebbleStore)
	require.True(b, ok)
	commitTS := uint64(1)
	for i := range 100_000 {
		key := fmt.Appendf(nil, "!txn|lock|key-%08d", i)
		for _, op := range []OpType{OpTypePut, OpTypeDelete} {
			err = applier.ApplyMutationsRaftAt(b.Context(), []*KVPairMutation{{Op: op, Key: key, Value: []byte("lock")}}, nil, commitTS-1, commitTS, commitTS)
			require.NoError(b, err)
			commitTS++
		}
	}
	b.ResetTimer()
	for range b.N {
		rows, err := st.ScanAt(b.Context(), start, end, 1, math.MaxUint64)
		require.NoError(b, err)
		require.Empty(b, rows)
	}
}
