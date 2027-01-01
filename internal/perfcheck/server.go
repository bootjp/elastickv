package perfcheck

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	host             = "127.0.0.1"
	nodeCount        = 3
	minWALSegments   = 2
	maxServerUID     = 65535
	readyTimeout     = 40 * time.Second
	requestTimeout   = 5 * time.Second
	snapshotInterval = "1000000"
	fileMode         = 0o644
	dirMode          = 0o755
)

var (
	raftLeader  = regexp.MustCompile(`(?m)^elastickv_raft_leader_identity\{[^}]*leader_address="([^"]+)"[^}]*\} 1$`)
	raftVoters  = regexp.MustCompile(`(?m)^elastickv_raft_members\{[^}]*\} 3$`)
	raftApplied = regexp.MustCompile(`(?m)^elastickv_raft_applied_index\{[^}]*\} ([\d.e+]+)$`)
	raftTerm    = regexp.MustCompile(`(?m)^elastickv_raft_term\{[^}]*\} (\d+)$`)
)

type ports struct {
	Raft    int `json:"raft"`
	Redis   int `json:"redis"`
	Dynamo  int `json:"dynamo"`
	Health  int `json:"health"`
	Metrics int `json:"metrics"`
}

func address(port int) string { return net.JoinHostPort(host, strconv.Itoa(port)) }

func allocatePorts(ctx context.Context, n int) ([]ports, error) {
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	cfg := net.ListenConfig{}
	nodes := make([]ports, n)
	for i := range nodes {
		p := &nodes[i]
		for _, port := range []*int{&p.Raft, &p.Redis, &p.Dynamo, &p.Health, &p.Metrics} {
			listener, err := cfg.Listen(ctx, "tcp4", address(0))
			if err != nil {
				return nil, fmt.Errorf("reserve loopback port: %w", err)
			}
			listeners = append(listeners, listener)
			_, str, err := net.SplitHostPort(listener.Addr().String())
			if err != nil {
				return nil, fmt.Errorf("read reserved port: %w", err)
			}
			*port, err = strconv.Atoi(str)
			if err != nil {
				return nil, fmt.Errorf("parse reserved port: %w", err)
			}
		}
	}
	return nodes, nil
}

type server struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func launch(ctx context.Context, binary, root, logPath string, uid int, env, args []string) (*server, error) {
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, fileMode)
	if err != nil {
		return nil, fmt.Errorf("open server log: %w", err)
	}
	defer log.Close()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, env, log, log
	if uid > 0 && uid <= maxServerUID {
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{
			Uid: uint32(uid), Gid: uint32(uid), Groups: []uint32{},
		}}
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start server: %w", err)
	}
	process := &server{cmd: cmd, done: make(chan struct{})}
	go func() {
		process.err = cmd.Wait()
		close(process.done)
	}()
	return process, nil
}

func (s *server) alive() error {
	select {
	case <-s.done:
		if s.err != nil {
			return fmt.Errorf("server exited before shutdown: %w", s.err)
		}
		return errors.New("server exited normally before shutdown")
	default:
		return nil
	}
}

func (s *server) stop(sig syscall.Signal) error {
	if err := s.alive(); err != nil {
		return err
	}
	if err := s.cmd.Process.Signal(sig); err != nil {
		return fmt.Errorf("stop server: %w", err)
	}
	const grace = 10 * time.Second
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-s.done:
	case <-timer.C:
		_ = s.cmd.Process.Kill()
		<-s.done
		return errors.New("server did not stop before deadline")
	}
	if s.err == nil && sig == syscall.SIGTERM {
		return nil
	}
	if s.stoppedBy(sig) {
		return nil
	}
	if s.err != nil {
		return fmt.Errorf("unexpected shutdown result: %w", s.err)
	}
	return errors.New("server exited normally instead of by signal")
}

func (s *server) stoppedBy(sig syscall.Signal) bool {
	status, ok := s.cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && status.Signaled() && status.Signal() == sig
}

type cluster struct {
	binary, root, output string
	uid                  int
	ports                []ports
	nodes                map[int]*server
}

func serverArgs(p ports, node int, dir string) []string {
	return []string{
		fmt.Sprintf("--raftId=n%d", node+1), "--raftDataDir=" + dir, "--pprofAddress=",
		"--address=" + address(p.Raft), "--redisAddress=" + address(p.Redis),
		"--dynamoAddress=" + address(p.Dynamo), "--healthAddress=" + address(p.Health),
		"--metricsAddress=" + address(p.Metrics),
	}
}

func clusterEnv() []string {
	return []string{"PATH=/usr/bin:/bin", "GOMAXPROCS=2",
		"AWS_EC2_METADATA_DISABLED=true", "ELASTICKV_RAFT_SNAPSHOT_COUNT=" + snapshotInterval}
}

func (c *cluster) launch(ctx context.Context, node int) error {
	var peers, redis, dynamo []string
	for i, p := range c.ports {
		raft := address(p.Raft)
		peers = append(peers, fmt.Sprintf("n%d=%s", i+1, raft))
		redis = append(redis, raft+"="+address(p.Redis))
		dynamo = append(dynamo, raft+"="+address(p.Dynamo))
	}
	args := append(serverArgs(c.ports[node], node, filepath.Join(c.root, strconv.Itoa(node))),
		"--raftBootstrapMembers="+strings.Join(peers, ","),
		"--raftRedisMap="+strings.Join(redis, ","),
		"--raftDynamoMap="+strings.Join(dynamo, ","))
	path := filepath.Join(c.output, fmt.Sprintf("node-%d.log", node+1))
	s, err := launch(ctx, c.binary, c.root, path, c.uid, clusterEnv(), args)
	if err == nil {
		c.nodes[node] = s
	}
	return err
}

func (c *cluster) stop(node int) error {
	s := c.nodes[node]
	delete(c.nodes, node)
	if err := s.stop(syscall.SIGKILL); err != nil {
		return fmt.Errorf("voter %d: %w", node+1, err)
	}
	return nil
}

func (c *cluster) close() error {
	var errs []error
	for node := range c.nodes {
		if err := c.stop(node); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func fetch(ctx context.Context, port int, path string) ([]byte, error) {
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address(port)+path, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("make probe request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("probe %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("probe %s: HTTP %d", path, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read probe: %w", err)
	}
	return body, nil
}

func untilReady(ctx context.Context, timeout time.Duration, check func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	const poll = 200 * time.Millisecond
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		ok, err := check(ctx)
		if ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("readiness deadline: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

var errNodeNotReady = errors.New("voter readiness or metrics unavailable")

func (c *cluster) snapshot(ctx context.Context) (map[int][]byte, error) {
	metrics := make(map[int][]byte, len(c.nodes))
	for node, server := range c.nodes {
		if err := server.alive(); err != nil {
			return nil, fmt.Errorf("voter %d: %w", node+1, err)
		}
		p := c.ports[node]
		if _, err := fetch(ctx, p.Health, "/readyz"); err != nil {
			return nil, errors.Join(errNodeNotReady, err)
		}
		page, err := fetch(ctx, p.Metrics, "/metrics")
		if err != nil || !raftVoters.Match(page) {
			return nil, errors.Join(errNodeNotReady, err)
		}
		metrics[node] = page
	}
	return metrics, nil
}

type catchup struct {
	node  int
	index float64
}

func readGauge(pattern *regexp.Regexp, page []byte) (float64, bool) {
	match := pattern.FindAllSubmatch(page, -1)
	if len(match) != 1 {
		return 0, false
	}
	n, err := strconv.ParseFloat(string(match[0][1]), 64)
	return n, err == nil
}

func (c *cluster) commonLeader(metrics map[int][]byte) int {
	leaderAddr := ""
	for _, page := range metrics {
		match := raftLeader.FindAllSubmatch(page, -1)
		if len(match) != 1 {
			return -1
		}
		addr := string(match[0][1])
		if leaderAddr != "" && leaderAddr != addr {
			return -1
		}
		leaderAddr = addr
	}
	for i := range c.nodes {
		if address(c.ports[i].Raft) == leaderAddr {
			return i
		}
	}
	return -1
}

func (c *cluster) metricPath(label string, node int) string {
	return filepath.Join(c.output, fmt.Sprintf("%s-node-%d.prom", label, node+1))
}

func (c *cluster) ready(ctx context.Context, label string, after *catchup) (int, error) {
	leaderNode := -1
	err := untilReady(ctx, readyTimeout, func(ctx context.Context) (bool, error) {
		metrics, err := c.snapshot(ctx)
		if errors.Is(err, errNodeNotReady) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if after != nil {
			n, ok := readGauge(raftApplied, metrics[after.node])
			if !ok || n < after.index {
				return false, nil
			}
		}
		leaderNode = c.commonLeader(metrics)
		if leaderNode < 0 {
			return false, nil
		}
		for node, page := range metrics {
			if err := writeFile(c.metricPath(label, node), page); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return -1, fmt.Errorf("%s: %w", label, err)
	}
	return leaderNode, nil
}

func (c *cluster) readMetric(label string, node int, pattern *regexp.Regexp) (float64, error) {
	page, err := os.ReadFile(c.metricPath(label, node))
	if err != nil {
		return 0, fmt.Errorf("read metrics: %w", err)
	}
	n, ok := readGauge(pattern, page)
	if !ok {
		return 0, fmt.Errorf("voter %d: missing or ambiguous %s gauge", node+1, label)
	}
	return n, nil
}

func (c *cluster) walSegments(ctx context.Context) (map[string]map[string]int64, error) {
	result := make(map[string]map[string]int64)
	const waitForWAL = 25 * time.Second
	err := untilReady(ctx, waitForWAL, func(context.Context) (bool, error) {
		for i, node := range c.nodes {
			if err := node.alive(); err != nil {
				return false, err
			}
			dir := filepath.Join(c.root, strconv.Itoa(i))
			files, err := walSizes(dir)
			if err != nil {
				return false, err
			}
			result[strconv.Itoa(i+1)] = files
			if len(files) < minWALSegments {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("expected two retained WAL segments per voter: %w", err)
	}
	return result, nil
}

func walSizes(dir string) (map[string]int64, error) {
	files := make(map[string]int64)
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if filepath.Ext(path) != ".wal" {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("read WAL segment metadata: %w", err)
		}
		if size := info.Size(); size > 0 {
			files[strings.TrimPrefix(path, dir+string(os.PathSeparator))] = size
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect retained WAL: %w", err)
	}
	return files, nil
}
