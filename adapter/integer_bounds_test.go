package adapter

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoKeyEncodingVersionBounds(t *testing.T) {
	v, err := parseDynamoKeyEncodingVersion(math.MaxInt)
	require.NoError(t, err)
	require.Equal(t, math.MaxInt, v)
	_, err = parseDynamoKeyEncodingVersion(math.MaxInt + 1)
	require.ErrorIs(t, err, errDynamoKeyEncodingVersionOverflow)
}
