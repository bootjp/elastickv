package kv

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseRawKVScanLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		env  string
		want int
	}{
		{"", 1024}, {"invalid", 1024}, {"0", 1024}, {"-1", 1024},
		{"2147483648", 1024}, {"1", 1}, {"2048", 2048},
	} {
		require.EqualValues(t, test.want, parseRawKVScanLimit(test.env))
	}
}

func TestRawKVScanLimit(t *testing.T) {
	t.Parallel()
	page, err := RawKVScanLimit(rawKVScanPageLimit)
	require.NoError(t, err)
	require.EqualValues(t, rawKVScanPageLimit, page)

	_, err = RawKVScanLimit(rawKVScanPageLimit + 1)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	advertised, ok := rawKVScanLimitFromError(err)
	require.True(t, ok)
	require.Equal(t, rawKVScanPageLimit, advertised)

	_, err = RawKVScanLimit(-1)
	require.ErrorIs(t, err, ErrInvalidRequest)
}
