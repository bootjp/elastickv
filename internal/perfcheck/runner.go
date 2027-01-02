package perfcheck

import (
	"context"
	"debug/buildinfo"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"time"
)

const (
	containerImage = "debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979"
	serverUID      = 65534
	capabilityFlag = "--cap-add"
	envFlag        = "--env"
	mountFlag      = "--mount"
)

// RunConfig denotes the two already checked out revisions for a CI check.
type RunConfig struct {
	Profile, Output, Scratch string
	BaseDir, HeadDir         string
	BaseSHA, HeadSHA         string
	Harness                  string
	Seconds                  int
}

func normalize(paths ...*string) error {
	for _, path := range paths {
		absolute, err := filepath.Abs(*path)
		if err != nil {
			return fmt.Errorf("resolve %s: %w", *path, err)
		}
		*path = absolute
	}
	return nil
}

func defaultRunPaths(cfg *RunConfig) error {
	if cfg.Output != "" && cfg.Scratch != "" {
		return nil
	}
	root, err := os.MkdirTemp("", "elastickv-perfcheck-")
	if err != nil {
		return fmt.Errorf("create temporary performance run directory: %w", err)
	}
	if cfg.Output == "" {
		cfg.Output = filepath.Join(root, "results")
	}
	if cfg.Scratch == "" {
		cfg.Scratch = filepath.Join(root, "build")
	}
	fmt.Printf("Performance evidence %s\nPerformance scratch %s\n", cfg.Output, cfg.Scratch)
	return nil
}

func command(ctx context.Context, dir, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	result, err := cmd.Output()
	if err != nil {
		if e := new(exec.ExitError); errors.As(err, &e) {
			return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(e.Stderr)))
		}
		return "", fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return strings.TrimSpace(string(result)), nil
}

func logged(ctx context.Context, dir, log, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	return logCommand(cmd, log)
}

func logCommand(cmd *exec.Cmd, path string) error {
	out, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create command log: %w", err)
	}
	defer out.Close()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w (see %s)", filepath.Base(cmd.Path), err, path)
	}
	return nil
}

func verifyCheckout(ctx context.Context, repo, sha string) error {
	if !fullSHA.MatchString(sha) {
		return errors.New("expected full commit SHA")
	}
	got, err := command(ctx, repo, "git", "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	if got != sha {
		return fmt.Errorf("expected checkout %s, got %s", sha, got)
	}
	return nil
}

func verifyEvent(ctx context.Context, cfg RunConfig) error {
	switch os.Getenv("GITHUB_EVENT_NAME") {
	case pullRequestEvent:
		parents, err := command(ctx, cfg.HeadDir, "git", "show", "-s", "--format=%P", "HEAD")
		if err != nil {
			return err
		}
		want := []string{cfg.BaseSHA, os.Getenv("PR_HEAD")}
		if !slices.Equal(strings.Fields(parents), want) {
			return errors.New("expected test merge of the event's base and pull request head")
		}
	case "merge_group":
		if cfg.HeadSHA != os.Getenv("QUEUE_HEAD") {
			return errors.New("checkout does not match the merge group")
		}
	case "", "push", "workflow_dispatch":
	default:
		return errors.New("unexpected CI event")
	}
	return nil
}

func prepareRun(ctx context.Context, cfg RunConfig) (map[string]string, error) {
	paths := map[string]string{baseline: cfg.BaseDir, candidate: cfg.HeadDir}
	if err := verifyCheckout(ctx, cfg.BaseDir, cfg.BaseSHA); err != nil {
		return nil, err
	}
	if err := verifyCheckout(ctx, cfg.HeadDir, cfg.HeadSHA); err != nil {
		return nil, err
	}
	if err := verifyEvent(ctx, cfg); err != nil {
		return nil, err
	}
	return paths, mkdir(cfg.Scratch)
}

func toolchain(ctx context.Context) string {
	version, _ := command(ctx, "", "go", "version")
	return version
}

// Run builds the measured binaries and runs a standalone, API, gRPC or WAL
// comparison. CI event metadata is checked before either source tree is built.
func Run(ctx context.Context, cfg RunConfig) (int, error) {
	if err := defaultRunPaths(&cfg); err != nil {
		return failedExit, err
	}
	if err := normalize(&cfg.BaseDir, &cfg.HeadDir, &cfg.Output, &cfg.Scratch, &cfg.Harness); err != nil {
		return failedExit, err
	}
	if cfg.Profile == WAL {
		return runWAL(ctx, cfg)
	}
	paths, err := prepareRun(ctx, cfg)
	if err != nil {
		return failedExit, err
	}
	p, err := selectProfile(cfg.Profile, cfg.Seconds)
	if err != nil {
		return failedExit, err
	}
	return runServers(ctx, cfg, p, paths)
}

type runner struct {
	cfg      RunConfig
	profile  profile
	binaries string
	driver   string
	probe    string
}

func copyExecutable(src, dst string) error {
	source, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open runner executable: %w", err)
	}
	defer source.Close()
	target, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, dirMode)
	if err != nil {
		return fmt.Errorf("create runner executable: %w", err)
	}
	_, copyErr := io.Copy(target, source)
	if err := join(copyErr, target.Close()); err != nil {
		return fmt.Errorf("copy runner executable: %w", err)
	}
	return nil
}

func newRunner(ctx context.Context, cfg RunConfig, p profile) (runner, error) {
	r := runner{cfg: cfg, profile: p, binaries: filepath.Join(cfg.Scratch, "binaries")}
	if p.name != Legacy {
		if err := mkdir(cfg.Output); err != nil {
			return r, err
		}
	}
	if err := mkdir(r.binaries); err != nil {
		return r, err
	}
	driver, err := os.Executable()
	if err != nil {
		return r, fmt.Errorf("identify runner executable: %w", err)
	}
	r.driver = filepath.Join(r.binaries, "perfcheck")
	if err := r.prepareDriver(ctx, driver); err != nil {
		return r, err
	}
	if p.name == GRPC {
		sha, err := command(ctx, cfg.Harness, "git", "rev-parse", "HEAD")
		if err != nil {
			return r, err
		}
		r.probe = filepath.Join(r.binaries, "probe")
		if err := r.build(ctx, cfg.Harness, sha, r.probe, "./cmd/grpc-latency-probe"); err != nil {
			return r, err
		}
	}
	return r, nil
}

func (r runner) prepareDriver(ctx context.Context, self string) error {
	if runtime.GOOS == "linux" || r.profile.name == Legacy {
		return copyExecutable(self, r.driver)
	}
	sha, err := command(ctx, r.cfg.Harness, "git", "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	return r.build(ctx, r.cfg.Harness, sha, r.driver, "./cmd/perfcheck")
}

func (r runner) build(ctx context.Context, repo, sha, binary, pkg string) error {
	if err := verifyCheckout(ctx, repo, sha); err != nil {
		return err
	}
	logDir := r.cfg.Output
	if r.profile.name == Legacy {
		logDir = r.cfg.Scratch
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-buildvcs=true", "-o", binary, pkg)
	cmd.Dir, cmd.Env = repo, buildEnv(r.profile.name)
	if err := logCommand(cmd, filepath.Join(logDir, filepath.Base(binary)+"-build.log")); err != nil {
		return err
	}
	return verifyBuildInfo(binary, sha, logDir)
}

func buildEnv(profileName string) []string {
	var env []string
	for _, item := range os.Environ() {
		if !strings.HasPrefix(item, "GH_TOKEN=") && !strings.HasPrefix(item, "GITHUB_TOKEN=") &&
			(profileName == Legacy || (!strings.HasPrefix(item, "CGO_ENABLED=") && !strings.HasPrefix(item, "GOOS="))) {
			env = append(env, item)
		}
	}
	if profileName != Legacy {
		env = append(env, "CGO_ENABLED=0", "GOOS=linux")
	}
	return env
}

func verifyBuildInfo(binary, sha, logDir string) error {
	info, err := buildinfo.ReadFile(binary)
	if err != nil {
		return fmt.Errorf("read binary build information: %w", err)
	}
	settings := make(map[string]string)
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	if settings["vcs.revision"] != sha || settings["vcs.modified"] != "false" {
		return fmt.Errorf("%s: wrong or modified source revision", filepath.Base(binary))
	}
	return writeFile(filepath.Join(logDir, filepath.Base(binary)+"-build-info.txt"), []byte(info.String()))
}

func (r runner) server(sha string) string { return filepath.Join(r.binaries, sha+".server") }

func (r runner) buildServer(ctx context.Context, dir, sha string) error {
	if _, err := os.Stat(r.server(sha)); err == nil {
		return nil
	}
	return r.build(ctx, dir, sha, r.server(sha), ".")
}

func runServers(ctx context.Context, cfg RunConfig, p profile, paths map[string]string) (int, error) {
	r, err := newRunner(ctx, cfg, p)
	if err != nil {
		return failedExit, err
	}
	for _, side := range []string{baseline, candidate} {
		sha := cfg.BaseSHA
		if side == candidate {
			sha = cfg.HeadSHA
		}
		if err := r.buildServer(ctx, paths[side], sha); err != nil {
			return failedExit, err
		}
	}
	if p.name == Legacy {
		return r.runLegacy(ctx)
	}
	rows, err := r.compare(ctx, cfg.BaseSHA, cfg.HeadSHA, false)
	if err != nil {
		return failedExit, err
	}
	return publish(p.table(rows), regressions(rows))
}

func (r runner) runLegacy(ctx context.Context) (int, error) {
	cfg := MeasurementConfig{Profile: Legacy, Output: r.cfg.Output, BaseSHA: r.cfg.BaseSHA, HeadSHA: r.cfg.HeadSHA,
		BaseBinary: r.server(r.cfg.BaseSHA), HeadBinary: r.server(r.cfg.HeadSHA)}
	exit, err := Measure(ctx, cfg)
	if err != nil {
		return exit, err
	}
	if err := writeJSON(filepath.Join(cfg.Output, "versions.json"), map[string]string{
		"go": toolchain(ctx), baseline: cfg.BaseSHA, candidate: cfg.HeadSHA,
	}); err != nil {
		return failedExit, err
	}
	data, err := os.ReadFile(filepath.Join(cfg.Output, "summary.md"))
	if err != nil {
		return failedExit, fmt.Errorf("read legacy summary: %w", err)
	}
	if _, err := publish(string(data), exit != 0); err != nil {
		return failedExit, err
	}
	return exit, nil
}

func publish(report string, failed bool) (int, error) {
	fmt.Print(report)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		if err := appendSummary(path, report); err != nil {
			return failedExit, err
		}
	}
	if failed {
		return regressionExit, nil
	}
	return 0, nil
}

func appendSummary(path, report string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("open step summary directory: %w", err)
	}
	defer root.Close()
	file, err := root.OpenFile(filepath.Base(path), os.O_APPEND|os.O_CREATE|os.O_WRONLY, fileMode)
	if err != nil {
		return fmt.Errorf("open step summary: %w", err)
	}
	_, err = io.WriteString(file, report+"\n")
	if err := join(err, file.Close()); err != nil {
		return fmt.Errorf("publish step summary: %w", err)
	}
	return nil
}

func (r runner) compare(ctx context.Context, base, head string, confirmation bool) ([]row, error) {
	name := base[:12] + "-" + head[:12]
	if r.profile.name == API {
		name = "results"
	}
	if confirmation {
		name += "-confirmation"
	}
	runPath := filepath.Join(r.cfg.Output, name)
	args := []string{"--network", "none", "--read-only", "--pids-limit", "512",
		"--cap-drop", "ALL", capabilityFlag, "CHOWN", capabilityFlag, "DAC_OVERRIDE", capabilityFlag, "KILL",
		capabilityFlag, "SETUID", capabilityFlag, "SETGID", "--security-opt", "no-new-privileges",
		envFlag, "TMPDIR=/scratch", "--volume", "/scratch",
		envFlag, "GITHUB_RUN_ID", envFlag, "GITHUB_RUN_ATTEMPT", envFlag, "GITHUB_WORKFLOW_SHA",
		mountFlag, "type=bind,src=" + r.binaries + ",dst=/binaries,readonly",
		mountFlag, "type=bind,src=" + r.cfg.Output + ",dst=/evidence",
		containerImage, "/binaries/perfcheck", "measure",
		"--profile", r.profile.name, "--server-uid", fmt.Sprint(serverUID),
		"--baseline", "/binaries/" + filepath.Base(r.server(base)), "--candidate", "/binaries/" + filepath.Base(r.server(head)),
		"--base-sha", base, "--candidate-sha", head, "--output", "/evidence/" + name}
	if r.cfg.Seconds != 0 {
		args = append(args, "--seconds", fmt.Sprint(r.cfg.Seconds))
	}
	if r.probe != "" {
		args = append(args, "--probe", "/binaries/probe")
	}
	exit, err := runContainer(ctx, filepath.Join(r.cfg.Output, name+"-docker.log"), args...)
	if err != nil {
		return nil, err
	}
	cfg := MeasurementConfig{BaseSHA: base, HeadSHA: head, BaseBinary: r.server(base),
		HeadBinary: r.server(head), Probe: r.probe, UID: serverUID}
	expected, err := metadata(cfg, r.profile, r.driver)
	if err != nil {
		return nil, err
	}
	return verifyResult(runPath, expected, r.profile, exit)
}

func verifyResult(path string, expected runMetadata, p profile, exit int) ([]row, error) {
	var v verdict
	if err := readJSON(filepath.Join(path, "verdict.json"), &v); err != nil {
		return nil, err
	}
	runFile, rowsFile := filepath.Join(path, "run.json"), filepath.Join(path, "rows.json")
	if err := verifyDigests(map[string]string{runFile: v.Metadata, rowsFile: v.Rows}); err != nil {
		return nil, err
	}
	var got runMetadata
	if err := readJSON(runFile, &got); err != nil {
		return nil, err
	}
	expected.Platform, expected.CPUs = got.Platform, got.CPUs
	if !reflect.DeepEqual(got, expected) {
		return nil, errors.New("result profile, revision, binaries or run identity does not match")
	}
	if v.Result == invalid && exit == failedExit {
		return nil, fmt.Errorf("comparison did not produce measurements; see %s", filepath.Join(path, "summary.md"))
	}
	var rows []row
	if err := readJSON(rowsFile, &rows); err != nil {
		return nil, err
	}
	if err := p.verifyRows(rows); err != nil {
		return nil, err
	}
	if err := verifyOutcome(exit, v.Result, regressions(rows)); err != nil {
		return nil, err
	}
	return rows, nil
}

func verifyDigests(files map[string]string) error {
	for file, expected := range files {
		got, err := digest(file)
		if err != nil || got != expected {
			return fmt.Errorf("incorrect result digest for %s", filepath.Base(file))
		}
	}
	return nil
}

func verifyOutcome(exit int, result string, failed bool) error {
	if !failed && exit == 0 && result == pass || failed && exit == regressionExit && result == regression {
		return nil
	}
	return errors.New("verdict, process exit and regression rows do not agree")
}

func (p profile) signals() map[signal]bool {
	set := make(map[signal]bool)
	for _, phase := range p.phases {
		for _, role := range p.roles {
			for _, op := range p.operations {
				for _, metric := range []string{"wire", "scheduled"} {
					for _, point := range p.percentiles {
						set[signal{phase, role, op, fmt.Sprintf("%s p%d", metric, point.rank)}] = true
					}
				}
			}
			if p.name == GRPC {
				set[signal{phase, role, put, rejectMetric}] = true
			}
		}
	}
	return set
}

func (p profile) missingPutLatency(rows []row) map[signal]bool {
	if p.name != GRPC {
		return nil
	}
	unavailable := make(map[signal]bool)
	for _, r := range rows {
		if r.Operation == put && r.Metric == rejectMetric && r.Regression &&
			len(r.CandidateRounds) == p.rounds && slices.Contains(r.CandidateRounds, percent) {
			unavailable[r.signal()] = true
		}
	}
	return unavailable
}

func (p profile) verifyRows(rows []row) error {
	expected, unavailable := p.signals(), p.missingPutLatency(rows)
	for _, r := range rows {
		id := r.signal()
		if !expected[id] {
			return errors.New("duplicate or unexpected comparison row")
		}
		delete(expected, id)
		if !p.validPairedHits(r) {
			return errors.New("invalid paired hit count")
		}
		missingCandidate := r.Operation == put && r.Metric != rejectMetric &&
			unavailable[signal{r.Phase, r.Role, put, rejectMetric}]
		if !p.validComparisonValues(r, missingCandidate) {
			return errors.New("invalid comparison value")
		}
	}
	if len(expected) != 0 {
		return errors.New("missing comparison rows")
	}
	return nil
}

func (p profile) validPairedHits(r row) bool {
	roundLatency := (p.name == API || p.name == GRPC) && r.Metric != rejectMetric
	return r.Hits >= 0 && r.Hits <= p.rounds && (roundLatency || r.Regression == (r.Hits >= p.hits))
}

func (p profile) validComparisonValues(r row, missingCandidate bool) bool {
	if !r.validValues(missingCandidate) {
		return false
	}
	if missingCandidate || r.Metric == rejectMetric || (p.name != API && p.name != GRPC) {
		return true
	}
	return p.validLatencyComparison(r)
}

func (p profile) validLatencyComparison(r row) bool {
	if !p.validLatencyRounds(r.BaselineRoundsMS, *r.BaselineMS) ||
		!p.validLatencyRounds(r.CandidateRoundsMS, *r.CandidateMS) {
		return false
	}
	for _, point := range p.percentiles {
		if strings.HasSuffix(r.Metric, fmt.Sprintf(" p%d", point.rank)) {
			hits, regression := p.latencyOutcome(nanoseconds(r.BaselineRoundsMS), nanoseconds(r.CandidateRoundsMS), point.floor)
			return r.Hits == hits && r.Regression == regression
		}
	}
	return false
}

func nanoseconds(ms []float64) []int64 {
	ns := make([]int64, len(ms))
	for i, value := range ms {
		ns[i] = int64(math.Round(value * float64(time.Millisecond)))
	}
	return ns
}

func (p profile) validLatencyRounds(values []float64, aggregate float64) bool {
	return len(values) == p.rounds && !slices.ContainsFunc(values, func(v float64) bool {
		return !validMeasurement("latency", v)
	}) && median(values) == aggregate
}

func (r row) validValues(missingCandidate bool) bool {
	a, b := r.values()
	if a == nil || !validMeasurement(r.Metric, *a) {
		return false
	}
	if missingCandidate {
		return b == nil && r.Hits == 0 && !r.Regression
	}
	return b != nil && validMeasurement(r.Metric, *b)
}

func validMeasurement(metric string, n float64) bool {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return false
	}
	if metric == rejectMetric {
		return n >= 0 && n <= percent
	}
	return n > 0
}

func showElapsed(started time.Time) {
	fmt.Printf("Runner elapsed %.1fs\n", time.Since(started).Seconds())
}
