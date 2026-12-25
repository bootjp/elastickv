package adapter

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestSQSReaperWalkCompletion(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	s := &SQSServer{store: st}
	prefix := []byte("byage/")
	require.NoError(t, st.PutAt(t.Context(), []byte("byage/a"), []byte("v"), 1, 0))
	require.NoError(t, st.PutAt(t.Context(), []byte("byage/b"), []byte("v"), 3, 0))
	for _, tc := range []struct {
		count    int
		complete bool
	}{{sqsReaperPerQueueBudget, false}, {sqsReaperPerQueueBudget - 1, true}} {
		visits := 0
		complete, err := s.walkByAgePages(t.Context(), prefix, 2, func(page []*store.KVPair, processed int) (bool, int, error) {
			visits++
			require.Zero(t, processed)
			require.Len(t, page, 1)
			require.Equal(t, []byte("byage/a"), page[0].Key)
			return true, tc.count, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, visits)
		require.Equal(t, tc.complete, complete)
	}
}
