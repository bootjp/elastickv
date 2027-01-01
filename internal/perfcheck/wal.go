package perfcheck

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	walTimeFloor     = 10
	walByteFloor     = 64
	walAllocsFloor   = 2
	walReadbackFloor = 2
	walTimePercent   = 135
	walAllocPercent  = 125
	walRounds        = 5
	walHits          = 4
	walBench         = "^Benchmark(AsyncWALPublishVerifiedRead|MVCCWALResumePair|MVCCWALUncommitted42MiB|MVCCWALMultiSegmentResume)$"
	nsPerOp          = "ns/op"
	readback         = "ms/readback"
)

var (
	cpuSuffix  = regexp.MustCompile(`-[0-9]+$`)
	walDecimal = regexp.MustCompile(`^\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][-+]?[0-9]+)?$`)
	benchmarks = []string{
		"BenchmarkAsyncWALPublishVerifiedRead",
		"BenchmarkMVCCWALMultiSegmentResume/full",
		"BenchmarkMVCCWALMultiSegmentResume/resume",
		"BenchmarkMVCCWALResumePair/full",
		"BenchmarkMVCCWALResumePair/resume",
		"BenchmarkMVCCWALUncommitted42MiB",
	}
)

type benchLimit struct {
	unit  string
	ratio *big.Rat
	floor *big.Rat
}

func walLimits(name string) []benchLimit {
	limits := []benchLimit{
		{nsPerOp, big.NewRat(walTimePercent, percent), big.NewRat(walTimeFloor, 1)},
		{"B/op", big.NewRat(walAllocPercent, percent), big.NewRat(walByteFloor, 1)},
		{"allocs/op", big.NewRat(walAllocPercent, percent), big.NewRat(walAllocsFloor, 1)},
	}
	if strings.HasPrefix(name, "BenchmarkMVCCWALMultiSegmentResume/") {
		limits = append(limits, benchLimit{readback, big.NewRat(walTimePercent, percent), big.NewRat(walReadbackFloor, 1)})
	}
	return limits
}

type benchRow map[string]*big.Rat
type benchRun map[string]benchRow

func readBenchRow(fields []string, name string) (benchRow, error) {
	if len(fields) < 4 || len(fields)%2 != 0 {
		return nil, fmt.Errorf("%s: malformed benchmark row", name)
	}
	n, err := strconv.Atoi(fields[1])
	if err != nil || n < 1 {
		return nil, fmt.Errorf("%s: invalid iteration count", name)
	}
	row := make(benchRow)
	for i := 2; i < len(fields); i += 2 {
		unit := fields[i+1]
		if row[unit] != nil {
			return nil, fmt.Errorf("%s: duplicate metric %s", name, unit)
		}
		v, err := parseWalValue(fields[i], unit)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		row[unit] = v
	}
	for _, limit := range walLimits(name) {
		if row[limit.unit] == nil {
			return nil, fmt.Errorf("%s: missing %s", name, limit.unit)
		}
	}
	return row, nil
}

func parseWalValue(number, unit string) (*big.Rat, error) {
	if !walDecimal.MatchString(number) {
		return nil, fmt.Errorf("invalid %s value", unit)
	}
	v, ok := new(big.Rat).SetString(number)
	if !ok || ((unit == nsPerOp || unit == readback) && v.Sign() <= 0) {
		return nil, fmt.Errorf("invalid %s value", unit)
	}
	return v, nil
}

func parseBenchmarks(data []byte) (benchRun, error) {
	parsed := make(benchRun)
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		fields := strings.Fields(line)
		name := cpuSuffix.ReplaceAllString(fields[0], "")
		if !slices.Contains(benchmarks, name) || parsed[name] != nil {
			return nil, fmt.Errorf("unexpected or duplicate benchmark %s", name)
		}
		row, err := readBenchRow(fields, name)
		if err != nil {
			return nil, err
		}
		parsed[name] = row
	}
	if len(parsed) != len(benchmarks) {
		return nil, errors.New("missing benchmark rows")
	}
	return parsed, nil
}

func ratMedian(values []*big.Rat) *big.Rat {
	sorted := slices.Clone(values)
	slices.SortFunc(sorted, func(a, b *big.Rat) int { return a.Cmp(b) })
	return sorted[len(sorted)/2]
}

func (m benchLimit) exceeds(old, next *big.Rat) bool {
	ratio := new(big.Rat).Mul(old, m.ratio)
	delta := new(big.Rat).Sub(next, old)
	return next.Cmp(ratio) > 0 && delta.Cmp(m.floor) > 0
}

func walTable(before, after []benchRun) (string, bool) {
	var report strings.Builder
	report.WriteString("| Benchmark | Metric | Base median | Candidate median | Result |\n|---|---|---:|---:|---|\n")
	failed := false
	for _, name := range benchmarks {
		for _, limit := range walLimits(name) {
			a, b := make([]*big.Rat, len(before)), make([]*big.Rat, len(after))
			hits := 0
			for i := range before {
				a[i], b[i] = before[i][name][limit.unit], after[i][name][limit.unit]
				if limit.exceeds(a[i], b[i]) {
					hits++
				}
			}
			old, next := ratMedian(a), ratMedian(b)
			result := "ok"
			if hits >= walHits && limit.exceeds(old, next) {
				failed, result = true, regression
			}
			fmt.Fprintf(&report, "| %s | %s | %s | %s | %s |\n", name, limit.unit, decimal(old), decimal(next), result)
		}
	}
	return report.String(), failed
}

func decimal(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	s, _ := r.Float64()
	return strconv.FormatFloat(s, 'g', -1, 64)
}

func runWAL(ctx context.Context, cfg RunConfig) (int, error) {
	paths, err := prepareRun(ctx, cfg)
	if err != nil {
		return failedExit, err
	}
	if err := mkdir(cfg.Output); err != nil {
		return failedExit, err
	}
	versions := map[string]string{"go": toolchain(ctx), baseline: cfg.BaseSHA, candidate: cfg.HeadSHA}
	if err := writeJSON(filepath.Join(cfg.Output, "versions.json"), versions); err != nil {
		return failedExit, err
	}
	binaries, err := buildWALTests(ctx, cfg, paths)
	if err != nil {
		return failedExit, err
	}
	if err := blockedSave(ctx, cfg.Output, paths[candidate], binaries[candidate]); err != nil {
		return failedExit, err
	}
	return sampleWAL(ctx, cfg, paths, binaries)
}

func buildWALTests(ctx context.Context, cfg RunConfig, paths map[string]string) (map[string]string, error) {
	binaries := make(map[string]string)
	for _, side := range []string{baseline, candidate} {
		path := filepath.Join(cfg.Scratch, side+".test")
		if err := walCommand(ctx, paths[side], filepath.Join(cfg.Output, side+"-build.log"), "go",
			"test", "-c", "-o", path, "./internal/raftengine/etcd"); err != nil {
			return nil, err
		}
		binaries[side] = path
	}
	return binaries, nil
}

func blockedSave(ctx context.Context, out, repo, binary string) error {
	path := filepath.Join(out, "blocked-save.txt")
	if err := walCommand(ctx, filepath.Join(repo, "internal/raftengine/etcd"), path, binary,
		"-test.v", "-test.run=^TestAsyncWALReadDuringBlockedSave$", "-test.timeout=60s"); err != nil {
		return err
	}
	output, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read blocked-save result: %w", err)
	}
	if !bytes.Contains(output, []byte("--- PASS: TestAsyncWALReadDuringBlockedSave ")) {
		return errors.New("missing blocked-save read test")
	}
	return nil
}

func sampleWAL(ctx context.Context, cfg RunConfig, paths, binaries map[string]string) (int, error) {
	runs := make(map[string][]benchRun)
	for i := range walRounds {
		for _, side := range trialOrder(i) {
			path := filepath.Join(cfg.Output, fmt.Sprintf("%s-%d.txt", side, i))
			if err := walCommand(ctx, filepath.Join(paths[side], "internal/raftengine/etcd"), path,
				binaries[side], "-test.run=^$", "-test.bench="+walBench, "-test.benchmem", "-test.benchtime=1s"); err != nil {
				return failedExit, err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return failedExit, fmt.Errorf("read benchmark result: %w", err)
			}
			parsed, err := parseBenchmarks(data)
			if err != nil {
				return failedExit, fmt.Errorf("parse %s pair %d: %w", side, i+1, err)
			}
			runs[side] = append(runs[side], parsed)
		}
	}
	table, failed := walTable(runs[baseline], runs[candidate])
	report := fmt.Sprintf("Base %s vs candidate %s\n\nFive paired samples. Fail if the median and at least four pairs exceed "+
		"35%% for time or 25%% for allocations and the absolute noise floor.\n\n%s", cfg.BaseSHA, cfg.HeadSHA, table)
	if err := writeFile(filepath.Join(cfg.Output, "summary.md"), []byte(report)); err != nil {
		return failedExit, err
	}
	return publish(report, failed)
}

func walCommand(ctx context.Context, dir, path, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
	return logCommand(cmd, path)
}
