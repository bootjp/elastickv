package etcd

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtectedAppendBatchSuffixBounds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		commit, index uint64
		want          bool
	}{
		{"empty", 1, 1, false},
		{"reversed", 2, 1, false},
		{"zero index", 1, 0, false},
		{"one entry", 1, 2, true},
		{"entry bound", 1, 1 + protectedAppendBatchEntries, true},
		{"over entry bound", 1, 2 + protectedAppendBatchEntries, false},
		{"half-open end overflow", math.MaxUint64 - 1, math.MaxUint64, false},
		{"last representable end", math.MaxUint64 - 2, math.MaxUint64 - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cursor := protectedAppendCursor{commit: tc.commit, index: tc.index}
			require.Equal(t, tc.want, cursor.boundedSuffix())
		})
	}
}
