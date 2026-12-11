package adapter

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoKeySegmentEncodingStaysByteCompatible(t *testing.T) {
	raw := []byte{'a', 0x00, 0x01, 0xff, 0x00}
	prefix := []byte{'a', 0x00, 0xff, 0x01, 0xff, 0x00, 0xff}
	require.Equal(t, prefix, encodeDynamoKeySegmentPrefix(raw))
	require.Equal(t, append(prefix, 0x00, 0x01), encodeDynamoKeySegment(raw))
	require.Equal(t, []byte{0x00, 0x01}, encodeDynamoKeySegment(nil))
}
