package perfcheck

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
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
	for i, old := range []int64{10, 10, 100, 100, 1000} {
		base[i][benchmarks[1]][readback] = big.NewRat(old, 1)
		next := []int64{25, 25, 150, 150, 5}[i]
		head[i][benchmarks[1]][readback] = big.NewRat(next, 1)
	}
	table, failed = walTable(base, head)
	require.False(t, failed)
	require.Contains(t, table, "| ms/readback | 100 | 25 | ok |")
}

func TestWALRequiresBlockedSaveBeforeBenchmarking(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		failed       bool
	}{
		{"missing", "PASS\n", true},
		{"skipped", "--- SKIP: TestAsyncWALReadDuringBlockedSave (0.00s)\nPASS\n", true},
		{"wrong test", "--- PASS: TestAnother (0.00s)\nPASS\n", true},
		{"failed exit", "--- PASS: TestAsyncWALReadDuringBlockedSave (0.00s)\n", true},
		{"executed", "--- PASS: TestAsyncWALReadDuringBlockedSave (0.00s)\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			execute := func(_ context.Context, log, binary string, args ...string) error {
				calls++
				if calls == 1 {
					require.Equal(t, candidate, binary)
					require.Contains(t, args, "-test.run=^"+blockedSaveTest+"$")
					if tc.name == "failed exit" {
						return errors.New("test process failed")
					}
					return writeFile(log, []byte(tc.output))
				}
				return writeFile(log, []byte(walFixture()))
			}
			cfg := RunConfig{Output: t.TempDir()}
			exit, err := checkWAL(t.Context(), cfg, map[string]string{baseline: baseline, candidate: candidate}, execute)
			if tc.failed {
				require.Error(t, err)
				require.Equal(t, failedExit, exit)
				require.Equal(t, 1, calls)
			} else {
				require.NoError(t, err)
				require.Zero(t, exit)
				require.Equal(t, 1+2*walRounds, calls)
			}
		})
	}
}

func TestCandidateWALUsesBaselineTestSources(t *testing.T) {
	base, head := t.TempDir(), t.TempDir()
	for _, root := range []string{base, head} {
		for _, dir := range []string{walPackage, "internal/testutil"} {
			require.NoError(t, os.MkdirAll(filepath.Join(root, dir), dirMode))
		}
	}
	testFile := filepath.Join(walPackage, "fixture_test.go")
	baseFixture := filepath.Join(base, testFile)
	headFixture := filepath.Join(head, testFile)
	headExtra := filepath.Join(head, walPackage, "extra_test.go")
	require.NoError(t, writeFile(baseFixture, []byte("baseline fixture")))
	require.NoError(t, writeFile(headFixture, []byte("candidate fixture")))
	require.NoError(t, writeFile(headExtra, []byte("extra fixture")))
	production := filepath.Join(head, walPackage, "engine.go")
	require.NoError(t, writeFile(production, []byte("production code")))
	replace, id, err := walOverlay(base, head)
	require.NoError(t, err)
	require.Equal(t, map[string]string{headFixture: baseFixture, headExtra: ""}, replace)
	require.Len(t, id, 64)
	require.NoError(t, writeFile(headFixture, []byte("updated candidate fixture")))
	_, nextID, err := walOverlay(base, head)
	require.NoError(t, err)
	require.Equal(t, id, nextID)
}
