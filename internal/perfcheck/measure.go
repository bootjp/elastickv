package perfcheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"time"
)

const (
	pass       = "PASS"
	regression = "REGRESSION"
	invalid    = "MEASUREMENT FAILED"
	baseline   = "baseline"
	candidate  = "candidate"
)

var fullSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

func join(a, b error) error { return errors.Join(a, b) }

// MeasurementConfig identifies artifacts for a direct, isolated comparison.
type MeasurementConfig struct {
	Profile, Output        string
	BaseSHA, HeadSHA       string
	BaseBinary, HeadBinary string
	Probe                  string
	Seconds, UID           int
	HealthyOnly            bool
}

type runMetadata struct {
	Base           string            `json:"baseline_sha"`
	Head           string            `json:"candidate_sha"`
	Digests        map[string]string `json:"binaries"`
	Tool           string            `json:"driver_sha256"`
	Probe          string            `json:"probe_sha256,omitempty"`
	Workload       string            `json:"workload,omitempty"`
	Profile        string            `json:"profile"`
	Platform       string            `json:"platform"`
	CPUs           int               `json:"cpus"`
	Rounds         int               `json:"rounds"`
	Phases         []string          `json:"phases"`
	Operations     []string          `json:"operations"`
	Roles          []string          `json:"roles"`
	Count          int               `json:"samples_per_api_and_role"`
	Interval       int64             `json:"interval_ms"`
	Ratio          float64           `json:"ratio_percent"`
	AbsoluteFloors map[int]float64   `json:"absolute_floors_ms"`
	RejectFloor    float64           `json:"noncommit_floor_percent,omitempty"`
	RejectWarning  float64           `json:"baseline_noncommit_warning_percent,omitempty"`
	RunID          string            `json:"run_id"`
	RunAttempt     string            `json:"run_attempt"`
	WorkflowSHA    string            `json:"workflow_sha"`
	UID            int               `json:"server_uid"`
}

type verdict struct {
	Result   string  `json:"result"`
	Elapsed  float64 `json:"elapsed_seconds"`
	Metadata string  `json:"metadata_sha256"`
	Rows     string  `json:"rows_sha256"`
}

func mkdir(path string) error {
	if err := os.Mkdir(path, dirMode); err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	return nil
}

func writeFile(path string, bytes []byte) error {
	if err := os.WriteFile(path, bytes, fileMode); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

func writeJSON(path string, data any) error {
	payload, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	return writeFile(path, append(payload, '\n'))
}

func readJSON(path string, data any) error {
	payload, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(payload, data); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func digest(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open file for digest: %w", err)
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", fmt.Errorf("read file for digest: %w", err)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func metadata(cfg MeasurementConfig, p profile, driver string) (runMetadata, error) {
	m := runMetadata{Base: cfg.BaseSHA, Head: cfg.HeadSHA, Digests: make(map[string]string),
		Workload: p.workload, Profile: p.name, Platform: runtime.GOOS + "/" + runtime.GOARCH,
		CPUs: runtime.NumCPU(), Rounds: p.rounds, Phases: p.phases, Operations: p.operations,
		Roles: p.roles, Count: p.count, Interval: p.interval.Milliseconds(), Ratio: float64(p.ratio),
		AbsoluteFloors: make(map[int]float64), RunID: os.Getenv("GITHUB_RUN_ID"),
		RunAttempt: os.Getenv("GITHUB_RUN_ATTEMPT"), WorkflowSHA: os.Getenv("GITHUB_WORKFLOW_SHA"),
		UID: cfg.UID}
	inputs := map[string]*string{driver: &m.Tool}
	if p.name == GRPC {
		inputs[cfg.Probe] = &m.Probe
		m.RejectFloor, m.RejectWarning = rejectFloor, rejectWarning
	}
	for path, target := range inputs {
		hash, err := digest(path)
		if err != nil {
			return m, err
		}
		*target = hash
	}
	for side, path := range map[string]string{baseline: cfg.BaseBinary, candidate: cfg.HeadBinary} {
		hash, err := digest(path)
		if err != nil {
			return m, err
		}
		m.Digests[side] = hash
	}
	for _, point := range p.percentiles {
		m.AbsoluteFloors[point.rank] = point.floor
	}
	return m, nil
}

func trialOrder(i int) []string {
	if i%2 == 0 {
		return []string{baseline, candidate}
	}
	return []string{candidate, baseline}
}

func (cfg MeasurementConfig) measure(ctx context.Context, p profile) ([]row, error) {
	runs := make(map[string][]trial)
	binaries := map[string]string{baseline: cfg.BaseBinary, candidate: cfg.HeadBinary}
	for i := range p.rounds {
		for _, side := range trialOrder(i) {
			var data trial
			var err error
			fmt.Printf("Pair %d %s\n", i+1, side)
			if p.name == Legacy {
				path := filepath.Join(cfg.Output, fmt.Sprintf("%s-%d", side, i))
				data, err = standaloneTrial(ctx, binaries[side], path)
				if err == nil {
					err = writeLegacySamples(path+".ns.json", data)
				}
			} else {
				name := filepath.Join(cfg.Output, fmt.Sprintf("pair-%d-%s", i+1, side))
				c := cluster{binary: binaries[side], output: name, uid: cfg.UID}
				data, err = c.runTrial(ctx, p, cfg.Probe)
			}
			if err != nil {
				return nil, fmt.Errorf("pair %d %s: %w", i+1, side, err)
			}
			runs[side] = append(runs[side], data)
		}
	}
	return p.compare(runs[baseline], runs[candidate])
}

func writeLegacySamples(path string, data trial) error {
	raw := make(map[string]map[string][]int64)
	for phase, roles := range data {
		raw[phase] = make(map[string][]int64)
		for op, samples := range roles[""] {
			for _, s := range samples {
				raw[phase][op] = append(raw[phase][op], s.Wire)
			}
		}
	}
	return writeJSON(path, raw)
}

func validateMeasurementUID(profile string, uid int) error {
	if profile == Legacy && uid != 0 {
		return errors.New("standalone measurement does not support --server-uid")
	}
	if uid < 0 || uid > maxServerUID || (uid != 0 && os.Geteuid() != 0) {
		return errors.New("server UID requires a root driver and a valid unprivileged UID")
	}
	return nil
}

func validateMeasurement(cfg *MeasurementConfig) error {
	if !fullSHA.MatchString(cfg.BaseSHA) || !fullSHA.MatchString(cfg.HeadSHA) {
		return errors.New("expected full commit SHAs")
	}
	if err := validateMeasurementUID(cfg.Profile, cfg.UID); err != nil {
		return err
	}
	if err := normalize(&cfg.BaseBinary, &cfg.HeadBinary, &cfg.Output); err != nil {
		return err
	}
	if cfg.Profile == GRPC {
		return normalize(&cfg.Probe)
	}
	return nil
}

// Measure runs one profile on two already built binaries. Expected regressions
// return an exit status of 1, while incomplete measurement returns 2.
func Measure(ctx context.Context, cfg MeasurementConfig) (int, error) {
	p, err := selectProfile(cfg.Profile, cfg.Seconds)
	if err != nil {
		return failedExit, err
	}
	if cfg.HealthyOnly && p.name != Legacy {
		p.phases = p.phases[:1]
	}
	if err := validateMeasurement(&cfg); err != nil {
		return failedExit, err
	}
	driver, err := os.Executable()
	if err != nil {
		return failedExit, fmt.Errorf("identify comparison driver: %w", err)
	}
	if err := mkdir(cfg.Output); err != nil {
		return failedExit, err
	}
	m, err := metadata(cfg, p, driver)
	if err != nil {
		return failedExit, err
	}
	return recordMeasurement(ctx, cfg, p, m)
}

func recordMeasurement(ctx context.Context, cfg MeasurementConfig, p profile, m runMetadata) (int, error) {
	path := filepath.Join(cfg.Output, "run.json")
	if err := writeJSON(path, m); err != nil {
		return failedExit, err
	}
	started := time.Now()
	rows, failure := cfg.measure(ctx, p)
	result, exit, table := pass, 0, p.table(rows)
	if failure != nil {
		result, exit, table = invalid, failedExit, failure.Error()
	} else if regressions(rows) {
		result, exit = regression, regressionExit
	}
	if rows == nil {
		rows = []row{}
	}
	elapsed := time.Since(started).Seconds()
	title := fmt.Sprintf("Base `%s` vs candidate `%s`\n\n**%s** (%.1fs)\n\n", cfg.BaseSHA, cfg.HeadSHA, result, elapsed)
	err := writeVerdict(cfg.Output, title+table+"\n", rows, verdict{Result: result, Elapsed: elapsed})
	fmt.Println(result)
	if err != nil {
		return failedExit, err
	}
	return exit, nil
}

func writeVerdict(root, report string, rows []row, v verdict) error {
	if err := writeFile(filepath.Join(root, "summary.md"), []byte(report)); err != nil {
		return err
	}
	rowPath := filepath.Join(root, "rows.json")
	if err := writeJSON(rowPath, rows); err != nil {
		return err
	}
	var err error
	v.Rows, err = digest(rowPath)
	if err != nil {
		return err
	}
	v.Metadata, err = digest(filepath.Join(root, "run.json"))
	if err != nil {
		return err
	}
	return writeJSON(filepath.Join(root, "verdict.json"), v)
}

func (c *cluster) runTrial(ctx context.Context, p profile, probe string) (_ trial, err error) {
	if err := mkdir(c.output); err != nil {
		return nil, err
	}
	c.root, err = os.MkdirTemp("", "perf-cluster-")
	if err != nil {
		return nil, fmt.Errorf("create cluster directory: %w", err)
	}
	defer os.RemoveAll(c.root)
	if c.uid > 0 {
		if err := os.Chown(c.root, c.uid, c.uid); err != nil {
			return nil, fmt.Errorf("assign cluster directory to server user: %w", err)
		}
	}
	c.ports, err = allocatePorts(ctx, nodeCount)
	if err != nil {
		return nil, err
	}
	c.nodes = make(map[int]*server)
	defer func() { err = join(err, c.close()) }()
	for node := range c.ports {
		if err := c.launch(ctx, node); err != nil {
			return nil, err
		}
	}
	return c.runCluster(ctx, p, probe)
}

func (c *cluster) prepare(ctx context.Context, p profile, probe string) (int, error) {
	lead, err := c.ready(ctx, "initial", nil)
	if err != nil {
		return -1, err
	}
	if p.name == GRPC {
		_, err = c.probe(ctx, probe, "seed", "grpc-seed", lead, "", nil)
	} else {
		err = seedAdapter(ctx, c, lead)
	}
	return lead, err
}

func (c *cluster) runCluster(ctx context.Context, p profile, probe string) (trial, error) {
	lead, err := c.prepare(ctx, p, probe)
	if err != nil {
		return nil, err
	}
	segments, err := c.walSegments(ctx)
	if err != nil {
		return nil, err
	}
	var other []int
	for node := range c.ports {
		if node != lead {
			other = append(other, node)
		}
	}
	if err := writeJSON(filepath.Join(c.output, "fixture.json"), map[string]any{
		"ports": c.ports, "leader": lead + 1, "follower": other[0] + 1, "spare": other[1] + 1,
		"segments": segments, "server_env": clusterEnv(),
	}); err != nil {
		return nil, err
	}
	rows, err := c.measureClusterPhase(ctx, p, probe, healthy, lead, other[0])
	if err != nil {
		return nil, fmt.Errorf("%s: %w", healthy, err)
	}
	result := trial{healthy: rows}
	if len(p.phases) == len(clusterPhases) {
		result[degraded], err = c.runDegraded(ctx, p, probe, lead, other[0], other[1])
	}
	return result, err
}

func (c *cluster) runDegraded(ctx context.Context, p profile, probe string, lead, follower, spare int) (streams, error) {
	if err := c.stop(spare); err != nil {
		return nil, err
	}
	rows, err := c.measureClusterPhase(ctx, p, probe, degraded, lead, follower)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", degraded, err)
	}
	return rows, c.recoverNode(ctx, p, probe, lead, spare)
}

func (c *cluster) probe(ctx context.Context, binary, mode, label string, node int, input string, args []string) (string, error) {
	const probeTimeout = 6 * time.Minute
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	path := filepath.Join(c.output, label+".json")
	log := filepath.Join(c.output, label+"-probe.log")
	//nolint:gosec // The reviewed probe is built by the runner or supplied explicitly for local comparison.
	command := exec.CommandContext(ctx, binary, append([]string{
		"-mode", mode, "-leader", address(c.ports[node].Raft),
	}, args...)...)
	command.Env = clusterEnv()
	stdout, err := os.Create(path)
	if err != nil {
		return "", fmt.Errorf("create probe output: %w", err)
	}
	defer stdout.Close()
	stderr, err := os.Create(log)
	if err != nil {
		return "", fmt.Errorf("create probe log: %w", err)
	}
	defer stderr.Close()
	command.Stdout, command.Stderr = stdout, stderr
	if input != "" {
		source, err := os.Open(input)
		if err != nil {
			return "", fmt.Errorf("open write evidence: %w", err)
		}
		defer source.Close()
		command.Stdin = source
	}
	if err := command.Run(); err != nil {
		return "", fmt.Errorf("%s probe: %w; see %s", label, err, filepath.Base(log))
	}
	return path, nil
}

func (c *cluster) stableTerm(name string, lead, follow int) error {
	for _, node := range []int{lead, follow} {
		before, err := c.readMetric(name+"-before", node, raftTerm)
		if err != nil {
			return err
		}
		after, err := c.readMetric(name, node, raftTerm)
		if err != nil {
			return err
		}
		if before != after {
			return fmt.Errorf("raft term changed on voter %d", node+1)
		}
	}
	return nil
}

func (c *cluster) measureClusterPhase(ctx context.Context, p profile, probe, name string, lead, follow int) (streams, error) {
	if err := c.checkLeader(ctx, name+"-before", lead); err != nil {
		return nil, err
	}
	if p.name == API {
		return adapterPhase(ctx, p, c, name, lead, follow)
	}
	path, err := c.probe(ctx, probe, "measure", name, lead, "", []string{
		"-follower", address(c.ports[follow].Raft), "-phase", name,
		"-count", fmt.Sprint(p.count), "-interval", p.interval.String(),
	})
	if err != nil {
		return nil, err
	}
	var result streams
	if err := readJSON(path, &result); err != nil {
		return nil, err
	}
	if err := p.validatePhase(result); err != nil {
		return nil, err
	}
	if err := c.checkLeader(ctx, name, lead); err != nil {
		return nil, err
	}
	if err := c.stableTerm(name, lead, follow); err != nil {
		return nil, err
	}
	return result, c.verifyProbe(ctx, p, probe, name, name+"-write-verification", lead)
}

func (c *cluster) checkLeader(ctx context.Context, label string, lead int) error {
	got, err := c.ready(ctx, label, nil)
	if err != nil {
		return err
	}
	if got != lead {
		return fmt.Errorf("%s: leader changed during measurement", label)
	}
	return nil
}

func (c *cluster) verifyProbe(ctx context.Context, p profile, probe, phase, label string, voter int) error {
	_, err := c.probe(ctx, probe, "verify", label, voter,
		filepath.Join(c.output, phase+".json"), []string{"-phase", phase, "-count", fmt.Sprint(p.count)})
	return err
}

func (c *cluster) recoverNode(ctx context.Context, p profile, probe string, lead, spare int) error {
	applied, err := c.readMetric(degraded, lead, raftApplied)
	if err != nil {
		return err
	}
	started := time.Now()
	if err := c.launch(ctx, spare); err != nil {
		return err
	}
	recovered, err := c.ready(ctx, "recovered", &catchup{node: spare, index: applied})
	if err != nil {
		return err
	}
	if p.name == GRPC {
		err = c.verifyProbe(ctx, p, probe, degraded, "grpc-restart-verification", spare)
	} else {
		for _, role := range roles {
			if err := verifyAdapterWrites(ctx, c.ports[spare].Dynamo, degraded+":"+role, p.count); err != nil {
				return err
			}
		}
	}
	if err != nil {
		return err
	}
	return writeJSON(filepath.Join(c.output, "recovery.json"), map[string]any{
		"recovery_seconds": time.Since(started).Seconds(), "leader": recovered + 1,
	})
}
