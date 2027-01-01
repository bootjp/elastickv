package perfcheck

import (
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func walFixture() string {
	var b strings.Builder
	b.WriteString("goos: linux\ngoarch: arm64\n")
	for _, name := range benchmarks {
		fmt.Fprintf(&b, "%s-2 10 100 ns/op 256 B/op 5 allocs/op", name)
		if strings.HasPrefix(name, "BenchmarkMVCCWALMultiSegmentResume/") {
			b.WriteString(" 45.5 ms/readback")
		}
		b.WriteByte('\n')
	}
	return b.String() + "PASS\n"
}

func TestParseBenchmarksFailsClosed(t *testing.T) {
	text := walFixture()
	data, err := parseBenchmarks([]byte(text))
	require.NoError(t, err)
	require.Len(t, data, len(benchmarks))
	require.Equal(t, "45.5", decimal(data[benchmarks[1]][readback]))
	for _, bad := range []string{
		strings.Replace(text, "45.5 ms/readback", "", 1),
		strings.Replace(text, "100 ns/op", "NaN ns/op", 1),
		strings.Replace(text, "100 ns/op", "0 ns/op", 1),
		strings.Replace(text, "100 ns/op", "1/2 ns/op", 1),
		strings.Replace(text, "256 B/op", "256 B/op 512 B/op", 1),
		strings.Replace(text, "10 100 ns/op", "0 100 ns/op", 1),
		text + "BenchmarkUnexpected 1 100 ns/op 0 B/op 0 allocs/op\n",
	} {
		_, err := parseBenchmarks([]byte(bad))
		require.Error(t, err)
	}
}

func TestWALComparisonKeepsExactFloorsAndPairedDecision(t *testing.T) {
	limit := walLimits(benchmarks[0])[0]
	before := big.NewRat(100, 1)
	require.False(t, limit.exceeds(before, big.NewRat(135, 1)))
	require.True(t, limit.exceeds(before, big.NewRat(13501, 100)))
	require.False(t, limit.exceeds(big.NewRat(1, 1), big.NewRat(11, 1)))
	base, head := make([]benchRun, walRounds), make([]benchRun, walRounds)
	for i := range base {
		var err error
		base[i], err = parseBenchmarks([]byte(walFixture()))
		require.NoError(t, err)
		head[i], err = parseBenchmarks([]byte(walFixture()))
		require.NoError(t, err)
	}
	for i := range 3 {
		head[i][benchmarks[1]][readback] = big.NewRat(100, 1)
	}
	_, failed := walTable(base, head)
	require.False(t, failed)
	head[3][benchmarks[1]][readback] = big.NewRat(100, 1)
	table, failed := walTable(base, head)
	require.True(t, failed)
	require.Contains(t, table, "| ms/readback | 45.5 | 100 | REGRESSION |")
}
