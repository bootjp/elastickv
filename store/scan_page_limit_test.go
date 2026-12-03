package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanPageLimit(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"", 1024}, {"0", 1024}, {"-5", 1024}, {"invalid", 1024},
		{"2147483648", 1024}, {"1", 1}, {"2048", 2048},
	} {
		t.Setenv(ScanPageLimitEnv, tc.value)
		require.Equal(t, tc.want, ScanPageLimit())
	}
}
