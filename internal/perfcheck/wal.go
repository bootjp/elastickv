package perfcheck

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	walPackage       = "internal/raftengine/etcd"
	blockedSaveTest  = "TestAsyncWALReadDuringBlockedSave"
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
	return compareWAL(ctx, cfg, paths)
}

func compareWAL(ctx context.Context, cfg RunConfig, paths map[string]string) (int, error) {
	versions := map[string]string{"go": toolchain(ctx), baseline: cfg.BaseSHA, candidate: cfg.HeadSHA}
	if err := writeJSON(filepath.Join(cfg.Output, "versions.json"), versions); err != nil {
		return failedExit, err
	}
	binaries, fixture, err := buildWALTests(ctx, cfg, paths)
	if err != nil {
		return failedExit, err
	}
	manifest := map[string]any{"baseline_sha": cfg.BaseSHA, "candidate_sha": cfg.HeadSHA,
		"run_id": os.Getenv("GITHUB_RUN_ID"), "run_attempt": os.Getenv("GITHUB_RUN_ATTEMPT"),
		"workflow_sha": os.Getenv("GITHUB_WORKFLOW_SHA"), "fixture_sha256": fixture}
	for side, binary := range binaries {
		sha, err := digest(binary)
		if err != nil {
			return failedExit, err
		}
		manifest[side+"_binary_sha256"] = sha
	}
	if err := writeJSON(filepath.Join(cfg.Output, "run.json"), manifest); err != nil {
		return failedExit, err
	}
	return checkWAL(ctx, cfg, binaries, walContainer)
}

// walOverlay presents the baseline's in-package test sources and shared test
// helpers to the candidate compiler. New candidate test files are hidden.
func walOverlay(base, head string) (map[string]string, string, error) {
	replace := make(map[string]string)
	hash := sha256.New()
	for _, dir := range []string{walPackage, "internal/testutil"} {
		selectFile := func(name string) bool {
			if dir == walPackage {
				return strings.HasSuffix(name, "_test.go")
			}
			return strings.HasSuffix(name, ".go")
		}
		headEntries, err := os.ReadDir(filepath.Join(head, dir))
		if err != nil {
			return nil, "", fmt.Errorf("list candidate WAL test sources: %w", err)
		}
		for _, entry := range headEntries {
			if selectFile(entry.Name()) {
				replace[filepath.Join(head, dir, entry.Name())] = ""
			}
		}
		baseEntries, err := os.ReadDir(filepath.Join(base, dir))
		if err != nil {
			return nil, "", fmt.Errorf("list baseline WAL test sources: %w", err)
		}
		for _, entry := range baseEntries {
			if !selectFile(entry.Name()) {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			source := filepath.Join(base, path)
			sum, err := digest(source)
			if err != nil {
				return nil, "", err
			}
			fmt.Fprintf(hash, "%s\x00%s\n", path, sum)
			replace[filepath.Join(head, path)] = source
		}
	}
	return replace, fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func buildWALTests(ctx context.Context, cfg RunConfig, paths map[string]string) (map[string]string, string, error) {
	replace, fixture, err := walOverlay(paths[baseline], paths[candidate])
	if err != nil {
		return nil, "", err
	}
	overlay := filepath.Join(cfg.Scratch, "wal-overlay.json")
	if err := writeJSON(overlay, struct{ Replace map[string]string }{replace}); err != nil {
		return nil, "", err
	}
	plain := filepath.Join(cfg.Scratch, "wal-baseline-overlay.json")
	if err := writeJSON(plain, struct{}{}); err != nil {
		return nil, "", err
	}
	overlays := map[string]string{baseline: plain, candidate: overlay}
	binaries := make(map[string]string)
	for _, side := range []string{baseline, candidate} {
		path := filepath.Join(cfg.Scratch, side+".test")
		cmd := exec.CommandContext(ctx, "go", "test", "-c", "-mod=readonly", "-o", path, "-overlay", overlays[side], "./"+walPackage)
		cmd.Dir, cmd.Env = paths[side], buildEnv(WAL)
		if err := logCommand(cmd, filepath.Join(cfg.Output, side+"-build.log")); err != nil {
			return nil, "", err
		}
		binaries[side] = path
	}
	return binaries, fixture, nil
}

type walExecutor func(ctx context.Context, log, binary string, args ...string) error

func blockedSave(ctx context.Context, path, binary string, execute walExecutor) error {
	if err := execute(ctx, path, binary, "-test.v", "-test.run=^"+blockedSaveTest+"$", "-test.timeout=60s"); err != nil {
		return err
	}
	output, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read blocked-save result: %w", err)
	}
	for line := range bytes.Lines(output) {
		if bytes.HasPrefix(line, []byte("--- PASS: "+blockedSaveTest+" (")) {
			return nil
		}
	}
	return errors.New("missing blocked-save read test")
}

func checkWAL(ctx context.Context, cfg RunConfig, binaries map[string]string, execute walExecutor) (int, error) {
	if err := blockedSave(ctx, filepath.Join(cfg.Output, "blocked-save.txt"), binaries[candidate], execute); err != nil {
		return failedExit, err
	}
	runs := make(map[string][]benchRun)
	for i := range walRounds {
		for _, side := range trialOrder(i) {
			path := filepath.Join(cfg.Output, fmt.Sprintf("%s-%d.txt", side, i))
			if err := execute(ctx, path, binaries[side], "-test.run=^$", "-test.bench="+walBench, "-test.benchmem", "-test.benchtime=1s"); err != nil {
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

func walContainer(ctx context.Context, log, binary string, args ...string) error {
	command := []string{"--network", "none", "--read-only", "--pids-limit", "512",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--env", "GOMAXPROCS=2", "--env", "TMPDIR=/scratch", "--volume", "/scratch",
		mountFlag, "type=bind,src=" + binary + ",dst=/wal.test,readonly", containerImage, "/wal.test"}
	exit, err := runContainer(ctx, log, append(command, args...)...)
	if err != nil {
		return err
	}
	if exit != 0 {
		return fmt.Errorf("WAL test container exited %d (see %s)", exit, log)
	}
	return nil
}
