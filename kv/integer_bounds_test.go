package kv

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTxnKeyLengthBounds(t *testing.T) {
	v, ok := uvarintToInt(math.MaxInt)
	require.True(t, ok)
	require.Equal(t, math.MaxInt, v)
	_, ok = uvarintToInt(math.MaxInt + 1)
	require.False(t, ok)
}
