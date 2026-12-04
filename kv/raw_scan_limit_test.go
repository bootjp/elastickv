package kv

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRawKVScanLimit(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{
		{"", 1024}, {"invalid", 1024}, {"0", 1024}, {"-1", 1024},
		{"2147483648", 1024}, {"1", 1}, {"2048", 2048},
	} {
		t.Setenv(rawKVScanLimitEnv, test.env)
		maxPage := LoadRawKVScanLimit()
		require.EqualValues(t, test.want, maxPage)
		page, err := RawKVScanLimit(int64(test.want), maxPage)
		require.NoError(t, err)
		require.Equal(t, test.want, page)
		_, err = RawKVScanLimit(int64(test.want)+1, maxPage)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		advertised, ok := rawKVScanLimitFromError(err)
		require.True(t, ok)
		require.EqualValues(t, test.want, advertised)
	}
}
