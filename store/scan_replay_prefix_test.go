package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestForwardScanPrefixesRetainsOnlyPossibleDuplicates(t *testing.T) {
	var seen forwardScanPrefixes
	visit := func(physical, key string, duplicate bool, want int) {
		t.Helper()
		require.Equal(t, duplicate, seen.visited([]byte(physical), []byte(key)))
		require.Len(t, seen.keys, want)
	}
	// An extension may precede the first physical version of its shorter key.
	visit("a\x01\x01", "a\x01", false, 1)
	visit("a\x01\x02", "a", false, 2)
	visit("a\x01\x03", "a\x01", true, 2)
	visit("a\x02\x01", "a\x02", false, 2)
	visit("a\x03", "a", true, 1)
	visit("b\x01", "b", false, 1)
}
