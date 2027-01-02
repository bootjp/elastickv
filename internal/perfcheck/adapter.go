package perfcheck

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	historyKeys   = 1152
	historyBytes  = 64 * 1024
	legacyHistory = 512
	legacyBytes   = 32 * 1024
	legacyTimeout = 10 * time.Second
	legacyWarmup  = 64
	legacyKeyset  = 32
	valuePadding  = 255
	startMargin   = 500 * time.Millisecond
	barrierLimit  = 180 * time.Second
	legacyClients = 2
)

func seedAdapter(ctx context.Context, c *cluster, leaderNode int) error {
	endpoint := c.ports[leaderNode]
	d := openDynamo(endpoint.Dynamo, requestTimeout)
	defer d.transport.CloseIdleConnections()
	if err := d.create(ctx); err != nil {
		return err
	}
	if err := d.put(ctx, "fixture", readValue); err != nil {
		return err
	}
	r, err := openRedis(ctx, endpoint.Redis, requestTimeout)
	if err != nil {
		return err
	}
	defer r.conn.Close()
	if err := r.seedSet(); err != nil {
		return err
	}
	value := strings.Repeat("x", historyBytes)
	for i := range historyKeys {
		if err := r.set(fmt.Sprintf("history:%d", i), value); err != nil {
			return err
		}
	}
	return nil
}

func valueFor(i int) string {
	return fmt.Sprintf("%08d%s", i, strings.Repeat("x", valuePadding))
}

func waitUntil(ctx context.Context, due time.Time) error {
	delay := time.Until(due)
	if delay <= 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("expired request slot: %w", err)
		}
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for request slot: %w", ctx.Err())
	}
}

func pace(ctx context.Context, p profile, start time.Time, request func(int) error) []sample {
	result := make([]sample, 0, p.count)
	deadline := start.Add(time.Duration(p.count)*p.interval + requestTimeout)
	for i := range p.count {
		due := start.Add(time.Duration(i) * p.interval)
		if waitUntil(ctx, due) != nil || time.Now().After(deadline) {
			break
		}
		sent := time.Now()
		err := request(i)
		end := time.Now()
		s := sample{Wire: end.Sub(sent).Nanoseconds(), Scheduled: end.Sub(due).Nanoseconds()}
		if err != nil {
			detail := err.Error()
			s.Error = &detail
		}
		result = append(result, s)
		if err != nil {
			break
		}
	}
	return result
}

func adapterWorker(ctx context.Context, p profile, endpoint ports, op, prefix string, start time.Time) ([]sample, error) {
	if op == members {
		r, err := openRedis(ctx, endpoint.Redis, requestTimeout)
		if err != nil {
			return nil, err
		}
		defer r.conn.Close()
		expected := setMembers()
		return pace(ctx, p, start, func(int) error { return r.checkMembers(expected) }), nil
	}
	d := openDynamo(endpoint.Dynamo, requestTimeout)
	defer d.transport.CloseIdleConnections()
	return pace(ctx, p, start, func(i int) error {
		if op == putItem {
			return d.put(ctx, fmt.Sprintf("%s:%d", prefix, i), valueFor(i))
		}
		return d.check(ctx, "fixture", readValue)
	}), nil
}

func adapterPhase(ctx context.Context, p profile, c *cluster, name string, leaderNode, followerNode int) (streams, error) {
	start := time.Now().Add(startMargin)
	result := streams{leader: {}, follower: {}}
	var mutex sync.Mutex
	group, work := errgroup.WithContext(ctx)
	nodes := map[string]int{leader: leaderNode, follower: followerNode}
	for roleIndex, role := range p.roles {
		endpoint := c.ports[nodes[role]]
		for opIndex, op := range p.operations {
			// Keep each stream's rate while spreading requests evenly across
			// the interval. A shared start previously synchronized all clients.
			stream := roleIndex*len(p.operations) + opIndex
			streamStart := start.Add(p.interval * time.Duration(stream) / time.Duration(len(p.roles)*len(p.operations)))
			group.Go(func() error {
				observations, err := adapterWorker(work, p, endpoint, op, name+":"+role, streamStart)
				mutex.Lock()
				result[role][op] = observations
				mutex.Unlock()
				return err
			})
		}
	}
	if err := group.Wait(); err != nil {
		return nil, fmt.Errorf("%s clients: %w", name, err)
	}
	if err := writeJSON(filepath.Join(c.output, name+".json"), result); err != nil {
		return nil, err
	}
	if err := p.validatePhase(result); err != nil {
		return nil, err
	}
	if err := c.checkLeader(ctx, name, leaderNode); err != nil {
		return nil, err
	}
	if err := c.stableTerm(name, leaderNode, followerNode); err != nil {
		return nil, err
	}
	for role, node := range map[string]int{leader: leaderNode, follower: followerNode} {
		if err := verifyAdapterWrites(ctx, c.ports[node].Dynamo, name+":"+role, p.count); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func verifyAdapterWrites(ctx context.Context, port int, prefix string, count int) error {
	d := openDynamo(port, requestTimeout)
	defer d.transport.CloseIdleConnections()
	for i := range count {
		key := fmt.Sprintf("%s:%d", prefix, i)
		if err := d.check(ctx, key, valueFor(i)); err != nil {
			return fmt.Errorf("read back acknowledged PutItem %s: %w", key, err)
		}
	}
	return nil
}

type rendezvous struct {
	mutex sync.Mutex
	wait  int
	ready chan struct{}
}

func newRendezvous() *rendezvous { return &rendezvous{ready: make(chan struct{}), wait: legacyClients} }

func (r *rendezvous) meet(ctx context.Context) error {
	r.mutex.Lock()
	r.wait--
	if r.wait == 0 {
		close(r.ready)
	}
	r.mutex.Unlock()
	ctx, cancel := context.WithTimeout(ctx, barrierLimit)
	defer cancel()
	select {
	case <-r.ready:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for paired clients: %w", ctx.Err())
	}
}

type legacyClient struct {
	write           func(string, string) error
	read            func(string) (string, error)
	writeOp, readOp string
}

func (c legacyClient) exercise(ctx context.Context, start *rendezvous, prefix string) (map[string][]sample, error) {
	values := make(map[string]string, legacyKeyset)
	times := map[string][]sample{c.writeOp: {}, c.readOp: {}}
	last := strconv.Itoa(((-legacyWarmup % legacyKeyset) + legacyKeyset) % legacyKeyset)
	for i := -legacyWarmup; i < legacyCount; i++ {
		if i == 0 {
			if err := start.meet(ctx); err != nil {
				return nil, err
			}
		}
		key := strconv.Itoa((i%legacyKeyset + legacyKeyset) % legacyKeyset)
		value := prefix + strconv.Itoa(i) + strings.Repeat("x", valuePadding)
		before := time.Now()
		if err := c.write(key, value); err != nil {
			return nil, err
		}
		sent := time.Now()
		actual, err := c.read(last)
		end := time.Now()
		if err != nil {
			return nil, err
		}
		values[key] = value
		if actual != values[last] {
			return nil, fmt.Errorf("%s: incorrect readback for %s", c.readOp, last)
		}
		last = key
		if i >= 0 {
			w, r := sent.Sub(before).Nanoseconds(), end.Sub(sent).Nanoseconds()
			times[c.writeOp] = append(times[c.writeOp], sample{Wire: w, Scheduled: w})
			times[c.readOp] = append(times[c.readOp], sample{Wire: r, Scheduled: r})
		}
	}
	actual, err := c.read(last)
	if err != nil {
		return nil, err
	}
	if actual != values[last] {
		return nil, fmt.Errorf("%s: incorrect final readback", c.readOp)
	}
	return times, nil
}

func (c legacyClient) seed() error {
	value := func(i int) string {
		s := strconv.Itoa(i)
		return s + strings.Repeat("x", legacyBytes-len(s))
	}
	for i := range legacyHistory {
		if err := c.write(fmt.Sprintf("history:%d", i), value(i)); err != nil {
			return err
		}
	}
	for _, i := range []int{0, legacyHistory - 1} {
		v, err := c.read(fmt.Sprintf("history:%d", i))
		if err != nil {
			return err
		}
		if v != value(i) {
			return fmt.Errorf("incorrect history readback for key %d", i)
		}
	}
	return nil
}

type legacyBarriers struct{ fresh, afterFresh, afterSeed, populated *rendezvous }

func (c legacyClient) run(ctx context.Context, barriers legacyBarriers, seed bool) (trial, error) {
	fresh, err := c.exercise(ctx, barriers.fresh, "F")
	if err != nil {
		return nil, err
	}
	if err := barriers.afterFresh.meet(ctx); err != nil {
		return nil, err
	}
	if seed {
		if err := c.seed(); err != nil {
			return nil, err
		}
	}
	if err := barriers.afterSeed.meet(ctx); err != nil {
		return nil, err
	}
	populated, err := c.exercise(ctx, barriers.populated, "P")
	if err != nil {
		return nil, err
	}
	return trial{"fresh": {"": fresh}, "populated": {"": populated}}, nil
}

func standaloneClients(ctx context.Context, endpoint ports) (trial, error) {
	group, ctx := errgroup.WithContext(ctx)
	barriers := legacyBarriers{newRendezvous(), newRendezvous(), newRendezvous(), newRendezvous()}
	var redis, dynamo trial
	group.Go(func() error {
		r, err := openRedis(ctx, endpoint.Redis, legacyTimeout)
		if err != nil {
			return err
		}
		defer r.conn.Close()
		client := legacyClient{write: r.set, writeOp: setOp, readOp: getOp,
			read: func(key string) (string, error) {
				header, err := r.command(getOp, key)
				if err != nil {
					return "", err
				}
				return r.bulk(header, legacyBytes)
			}}
		redis, err = client.run(ctx, barriers, true)
		return err
	})
	group.Go(func() error {
		d := openDynamo(endpoint.Dynamo, legacyTimeout)
		defer d.transport.CloseIdleConnections()
		if err := d.create(ctx); err != nil {
			return err
		}
		client := legacyClient{writeOp: putItem, readOp: getItem,
			write: func(key, value string) error { return d.put(ctx, key, value) },
			read:  func(key string) (string, error) { return d.get(ctx, key) }}
		var err error
		dynamo, err = client.run(ctx, barriers, false)
		return err
	})
	if err := group.Wait(); err != nil {
		return nil, fmt.Errorf("run standalone clients: %w", err)
	}
	for phase, ops := range dynamo {
		for op, samples := range ops[""] {
			redis[phase][""][op] = samples
		}
	}
	return redis, nil
}

func standaloneTrial(ctx context.Context, binary, path string) (_ trial, err error) {
	root, err := os.MkdirTemp("", "perf-standalone-")
	if err != nil {
		return nil, fmt.Errorf("create standalone data directory: %w", err)
	}
	defer os.RemoveAll(root)
	endpoints, err := allocatePorts(ctx, 1)
	if err != nil {
		return nil, err
	}
	endpoint := endpoints[0]
	server, err := launch(ctx, binary, root, path+".log", 0, os.Environ(),
		append(serverArgs(endpoint, 0, "data"), "--raftBootstrap"))
	if err != nil {
		return nil, err
	}
	defer func() { err = join(err, server.stop(syscall.SIGTERM)) }()
	const standaloneReady = 45 * time.Second
	if err := untilReady(ctx, standaloneReady, func(ctx context.Context) (bool, error) {
		if err := server.alive(); err != nil {
			return false, err
		}
		_, err := fetch(ctx, endpoint.Health, "/readyz")
		return err == nil, nil
	}); err != nil {
		return nil, fmt.Errorf("standalone server not ready: %w", err)
	}
	return standaloneClients(ctx, endpoint)
}
