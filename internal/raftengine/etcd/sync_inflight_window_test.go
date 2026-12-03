package etcd

import (
	"bytes"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Keep the steady Fresh frames small enough for the protected append
// classifier, with a committed suffix larger than the window plus one MsgApp.
const (
	inflightValueSize           = 96 << 10
	inflightWrites              = 128
	inflightLargeValueThreshold = 8 << 20
	inflightLargeWriteTimeout   = 30 * time.Second
)

type inflightGate struct {
	entered       chan struct{}
	release       chan struct{}
	start, finish sync.Once
}

func newInflightGate(t *testing.T) *inflightGate {
	g := &inflightGate{entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}
func (g *inflightGate) hold() {
	g.start.Do(func() { close(g.entered) })
	<-g.release
}
func (g *inflightGate) open() { g.finish.Do(func() { close(g.release) }) }
func (g *inflightGate) wait(t *testing.T) {
	t.Helper()
	testutil.Closed(t, g.entered, 5*time.Second, "schedule gate")
}

type inflightAppend struct {
	first, last uint64
	bytes       int
}
type inflightAckProgress struct {
	match, commit uint64
}

func inflightProgress(e *Engine, peer uint64) inflightAckProgress {
	status := e.rawNode.Status()
	return inflightAckProgress{status.Progress[peer].Match, status.GetCommit()}
}

type inflightSchedule struct {
	a, b, c, first                            uint64
	saveHeld                                  bool
	save, response, healthy, selected, suffix *inflightGate
	healthyEnqueued                           chan error
	revokeSelected                            *inflightGate
	target                                    atomic.Uint64
	attempts                                  atomic.Uint64
	saved                                     atomic.Uint64
	early                                     atomic.Bool
	// Only the leader owner writes the following fields. The pending proposal
	// cannot return until the healthy ACK passes the closing observation.
	measuring       bool
	emitted, cloned []inflightAppend
	selectedHealthy bool
	beforeHealthy   inflightAckProgress
	afterHealthy    chan inflightAckProgress
	initialState    tracker.StateType
	refillNext      uint64
	// A separate record covers the worker FIFO, including the injected failure.
	mu                 sync.Mutex
	queued, dispatched []inflightAppend
}

type inflightDisk struct {
	etcdstorage.Storage
	id      uint64
	current *atomic.Pointer[inflightSchedule]
}

func (d *inflightDisk) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	s := d.current.Load()
	track := s != nil && d.id == s.b && len(entries) > 0 && entries[len(entries)-1].GetIndex() >= s.first
	if track && s.saveHeld {
		s.save.hold()
	}
	err := d.Storage.Save(hs, entries)
	if track && err == nil {
		s.saved.Store(entries[len(entries)-1].GetIndex())
	}
	return err
}

func installInflightSchedule(current *atomic.Pointer[inflightSchedule], e *Engine) {
	e.persist = &inflightDisk{e.persist, e.nodeID, current}
	e.syncObserver = &syncRaftObserver{
		beforeStep: func(from uint64, kind raftpb.MessageType, index uint64, reject bool) func() {
			s := current.Load()
			if s == nil || e.nodeID != s.a || kind != raftpb.MsgAppResp || reject {
				return nil
			}
			return s.selectResponse(e, from, index)
		},
		appendBytes: func(to, first, last uint64, size int, preclone bool) {
			s := current.Load()
			if s == nil || e.nodeID != s.a || to != s.b {
				return
			}
			s.observeAppend(e, inflightAppend{first, last, size}, preclone)
		},
	}
	e.dispatchFn = func(ctx context.Context, req dispatchRequest) error {
		m := &req.msg
		s := current.Load()
		if s == nil {
			return e.transport.Dispatch(ctx, *m)
		}
		return s.dispatch(ctx, e, m)
	}
}

func (s *inflightSchedule) selectResponse(e *Engine, from, index uint64) func() {
	if from == s.b && index >= s.first && !s.selectedHealthy && !s.measuring {
		s.selected.hold()
		s.measuring = true
	}
	if from == s.c && index == s.target.Load() && s.measuring {
		s.beforeHealthy = inflightProgress(e, from)
		s.measuring = false
		s.selectedHealthy = true
		if s.revokeSelected != nil {
			s.revokeSelected.hold()
		}
		return func() { s.afterHealthy <- inflightProgress(e, from) }
	}
	return nil
}

func (s *inflightSchedule) observeAppend(e *Engine, m inflightAppend, preclone bool) {
	if preclone {
		s.mu.Lock()
		if len(s.queued) == 0 {
			s.initialState = e.rawNode.Status().Progress[s.b].State
		}
		s.queued = append(s.queued, m)
		s.mu.Unlock()
	}
	if !s.measuring {
		return
	}
	if preclone {
		if len(s.cloned) == 0 {
			s.refillNext = e.rawNode.Status().Progress[s.b].Next
		}
		s.cloned = append(s.cloned, m)
	} else {
		s.emitted = append(s.emitted, m)
	}
}

func (s *inflightSchedule) beforeLeaderSend(m *raftpb.Message) error {
	if m.GetTo() != s.b || m.GetType() != raftpb.MsgApp || len(m.Entries) == 0 {
		return nil
	}
	var size int
	for _, entry := range m.Entries {
		size += len(entry.Data)
	}
	s.mu.Lock()
	s.dispatched = append(s.dispatched, inflightAppend{m.Entries[0].GetIndex(), m.Entries[len(m.Entries)-1].GetIndex(), size})
	s.mu.Unlock()
	switch s.attempts.Add(1) {
	case 1:
		return status.Error(codes.Unavailable, "pre-delivery Append failure")
	case 2: // Deliver the real retry, allowing B to persist the probe.
	default:
		s.suffix.hold()
	}
	return nil
}

func (s *inflightSchedule) beforeLaggingResponse(m *raftpb.Message) error {
	if m.GetTo() != s.a {
		return nil
	}
	if m.GetType() == raftpb.MsgHeartbeatResp && len(m.Context) > 0 {
		return status.Error(codes.Unavailable, "read requires the independent healthy voter")
	}
	if m.GetType() == raftpb.MsgAppResp && !m.GetReject() && m.GetIndex() >= s.first {
		if s.saved.Load() < m.GetIndex() {
			s.early.Store(true)
		}
		s.response.hold()
	}
	return nil
}

func (s *inflightSchedule) dispatch(ctx context.Context, e *Engine, m *raftpb.Message) error {
	var fault error
	switch e.nodeID {
	case s.a:
		fault = s.beforeLeaderSend(m)
	case s.b:
		fault = s.beforeLaggingResponse(m)
	case s.c:
		if m.GetType() != raftpb.MsgAppResp || m.GetReject() || m.GetIndex() != s.target.Load() {
			break
		}
		s.healthy.hold()
		err := e.transport.Dispatch(ctx, *m)
		select {
		case s.healthyEnqueued <- err:
		default:
		}
		return err
	}
	if fault != nil {
		return fault
	}
	return e.transport.Dispatch(ctx, *m)
}

func requireInflightRead(t *testing.T, a *inflightMember, index uint64) {
	t.Helper()
	parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, op, err := a.arbiter.Begin(parent, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	read, err := a.engine.LinearizableRead(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, read, index)
}

func TestSyncInflightRefill(t *testing.T) {
	for _, mode := range []string{"response-held", "save-held"} {
		t.Run(mode, func(t *testing.T) { testSyncInflightRefill(t, mode == "save-held", false) })
	}
}

func TestSyncInflightRevokedHealthyACK(t *testing.T) {
	testSyncInflightRefill(t, false, true)
}

func startInflightCaller(t *testing.T, cancel context.CancelFunc, gates []*inflightGate, call func() error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	finished := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		for _, gate := range gates {
			if gate != nil {
				gate.open()
			}
		}
		testutil.Closed(t, finished, 5*time.Second, "proposal caller join")
	})
	go func() {
		defer close(finished)
		done <- call()
	}()
	return done
}

func TestSyncInflightCallerCleanup(t *testing.T) {
	joinedBeforeResources := false
	t.Run("abandoned-call", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		gate := newInflightGate(t)
		started, finished := make(chan struct{}), make(chan struct{})
		// The fallback keeps the RED case from leaving a caller behind.
		t.Cleanup(func() {
			cancel()
			gate.open()
			testutil.Closed(t, finished, 5*time.Second, "fallback caller join")
		})
		t.Cleanup(func() {
			select {
			case <-finished:
				joinedBeforeResources = true
			default:
			}
		})
		startInflightCaller(t, cancel, []*inflightGate{gate, nil}, func() error {
			close(started)
			<-ctx.Done()
			gate.hold()
			close(finished)
			return ctx.Err()
		})
		testutil.Closed(t, started, 5*time.Second, "caller start")
		// Leave before receiving the result, as an earlier fatal assertion does.
	})
	require.True(t, joinedBeforeResources, "caller must join before earlier resource cleanups")
}

func (s *inflightSchedule) checkSelectedACK(t *testing.T, a *inflightMember, committed uint64) {
	t.Helper()
	if s.revokeSelected != nil {
		s.revokeSelected.wait(t)
		a.transport.peerSession.owner.SuspendGroup(1)
		s.revokeSelected.open()
	}
	after := testutil.Recv(t, s.afterHealthy, 5*time.Second, "selected C ACK did not finish processing")
	target := s.target.Load()
	require.Equal(t, committed, s.beforeHealthy.commit)
	require.Less(t, s.beforeHealthy.match, target)
	t.Logf("selected C ACK %d: Match %d -> %d, commit %d -> %d", target, s.beforeHealthy.match, after.match, s.beforeHealthy.commit, after.commit)
	if s.revokeSelected != nil {
		require.Equal(t, s.beforeHealthy, after, "revoked C ACK advanced Raft")
		return
	}
	require.Equal(t, inflightAckProgress{target, target}, after, "selected C ACK must advance both Match and commit")
}

func testSyncInflightRefill(t *testing.T, saveHeld, revokeHealthy bool) {
	var current atomic.Pointer[inflightSchedule]
	cluster := newInflightCluster(t, 0, func(e *Engine) { installInflightSchedule(&current, e) })
	a, b, c := cluster.voters(t)
	write := cluster.writer(t, a)
	propose := func(i int, value []byte) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, write(ctx, i, value))
	}
	propose(0, []byte("warm"))
	warm := a.engine.AppliedIndex()
	requireInflightReplicated(t, a, b, c, warm)
	s := &inflightSchedule{a: a.peer.NodeID, b: b.peer.NodeID, c: c.peer.NodeID, first: warm + 1, saveHeld: saveHeld,
		afterHealthy: make(chan inflightAckProgress, 1),
		save:         newInflightGate(t), response: newInflightGate(t), healthy: newInflightGate(t), selected: newInflightGate(t), suffix: newInflightGate(t), healthyEnqueued: make(chan error, 1)}
	if revokeHealthy {
		s.revokeSelected = newInflightGate(t)
	}
	current.Store(s)
	propose(1, []byte("probe"))
	if saveHeld {
		s.save.wait(t)
		select {
		case <-s.response.entered:
			t.Fatal("B dispatched an ACK during Save")
		default:
		}
	} else {
		s.response.wait(t)
	}
	value := bytes.Repeat([]byte("v"), inflightValueSize)
	for i := range inflightWrites {
		propose(i+2, value)
	}
	committed := a.engine.AppliedIndex()
	require.Equal(t, s.first+inflightWrites, committed)
	require.Equal(t, warm, a.engine.Status().PerPeer[s.b].Match)
	requireInflightRead(t, a, committed)
	if saveHeld {
		s.save.open()
		s.response.wait(t)
	}
	require.Equal(t, s.first, s.saved.Load())
	s.target.Store(committed + 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := startInflightCaller(t, cancel, []*inflightGate{s.save, s.response, s.healthy, s.selected, s.suffix, s.revokeSelected}, func() error {
		return write(ctx, inflightWrites+2, []byte("final"))
	})
	s.healthy.wait(t)
	s.response.open()
	s.selected.wait(t)
	// The owner is parked before native admission. No other goroutine
	// operates the RawNode. This read-only inspection never advances it.
	pr := a.engine.rawNode.Status().Progress[s.b]
	require.Equal(t, tracker.StateProbe, pr.State)
	require.Equal(t, warm, pr.Match)
	s.healthy.open()
	require.NoError(t, testutil.Recv(t, s.healthyEnqueued, 5*time.Second, "healthy RPC did not enqueue"))
	require.Equal(t, committed, a.engine.AppliedIndex())
	s.selected.open()
	s.checkSelectedACK(t, a, committed)
	if revokeHealthy {
		cancel()
		require.Error(t, testutil.Recv(t, done, 5*time.Second, "canceled proposal did not return"))
		return
	}
	require.NoError(t, testutil.Recv(t, done, 5*time.Second, "healthy ACK did not commit"))
	require.Equal(t, tracker.StateReplicate, s.initialState)
	require.Equal(t, s.emitted, s.cloned)
	require.NotEmpty(t, s.emitted)
	var total, maxMessage int
	next := s.first + 1
	for _, m := range s.emitted {
		require.Equal(t, next, m.first)
		next = m.last + 1
		total += m.bytes
		maxMessage = max(maxMessage, m.bytes)
	}
	require.Equal(t, s.refillNext, next, "entire range was emitted by the initial refill")
	require.Equal(t, s.target.Load(), a.engine.AppliedIndex())
	requireInflightRead(t, a, s.target.Load())
	s.suffix.open()
	requireInflightReplicated(t, a, b, c, s.target.Load())
	for _, m := range cluster.members {
		got, err := m.store.GetAt(t.Context(), []byte("key"), 9999)
		require.NoError(t, err)
		require.Equal(t, "final", string(got))
	}
	s.mu.Lock()
	queued, dispatched := slices.Clone(s.queued), slices.Clone(s.dispatched)
	s.mu.Unlock()
	require.Equal(t, queued, dispatched)
	require.False(t, s.early.Load())
	require.LessOrEqual(t, maxMessage, defaultMaxSizePerMsg)
	require.GreaterOrEqual(t, total, 8<<20)
	t.Logf("committed lag suffix %d value bytes; before healthy Step %d messages, %d emitted and preclone payload bytes, largest %d; healthy commit/read and all-member catch-up through %d", inflightWrites*len(value), len(s.emitted), total, maxMessage, s.target.Load())
	require.LessOrEqual(t, total, (8<<20)+maxMessage)
}

func requireInflightReplicated(t *testing.T, a, b, c *inflightMember, index uint64) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		p := a.engine.Status().PerPeer
		assert.Equal(check, index, p[b.peer.NodeID].Match, "B Match")
		assert.Equal(check, index, p[c.peer.NodeID].Match, "C Match")
		assert.Equal(check, index, b.engine.AppliedIndex(), "B applied")
		assert.Equal(check, index, c.engine.AppliedIndex(), "C applied")
	}, 5*time.Second, time.Millisecond)
}

func TestSyncInflightNoFault(t *testing.T) {
	cluster := newInflightCluster(t, 0, func(*Engine) {})
	a, b, c := cluster.voters(t)
	write := cluster.writer(t, a)
	value := bytes.Repeat([]byte("v"), inflightValueSize)
	for i := range inflightWrites + 3 {
		payload := value
		switch i {
		case 0:
			payload = []byte("warm")
		case 1:
			payload = []byte("probe")
		case inflightWrites + 2:
			payload = []byte("final")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err := write(ctx, i, payload)
		cancel()
		require.NoError(t, err)
	}
	final := a.engine.AppliedIndex()
	requireInflightRead(t, a, final)
	require.Eventually(t, func() bool { return b.engine.AppliedIndex() == final && c.engine.AppliedIndex() == final }, 5*time.Second, time.Millisecond)
}

func TestSyncInflightCompatibilityBudgets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		size    int
		timeout time.Duration
	}{
		{"threshold", inflightLargeValueThreshold, 5 * time.Second},
		{"large", inflightLargeValueThreshold + 1, 30 * time.Second},
		{"following", len("following"), 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var caller context.Context
			var deadline time.Time
			start := time.Now()
			requireInflightCompatibilityWrite(t, func(ctx context.Context, _ int, _ []byte) error {
				caller = ctx
				var ok bool
				deadline, ok = ctx.Deadline()
				require.True(t, ok)
				return nil
			}, 0, make([]byte, tc.size))
			end := time.Now()
			require.False(t, deadline.Before(start.Add(tc.timeout)))
			require.False(t, deadline.After(end.Add(tc.timeout)))
			require.ErrorIs(t, caller.Err(), context.Canceled)
		})
	}
}

func requireInflightCompatibilityWrite(t *testing.T, write func(context.Context, int, []byte) error, i int, value []byte) {
	t.Helper()
	writeTimeout := 5 * time.Second
	if len(value) > inflightLargeValueThreshold {
		writeTimeout = inflightLargeWriteTimeout
	}
	ctx, cancel := context.WithTimeout(t.Context(), writeTimeout)
	defer cancel()
	err := write(ctx, i, value)
	if err != nil {
		t.Logf("compatibility write failed: bytes=%d caller=%v deadline=%t canceled=%t leadership_lost=%t admission_stale=%t admission_closed=%t",
			len(value), ctx.Err(), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled),
			errors.Is(err, raftengine.ErrLeadershipLost), errors.Is(err, raftadmission.ErrStale), errors.Is(err, raftadmission.ErrClosed))
	}
	require.NoError(t, err)
}

func TestSyncInflightMessageTargets(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target uint64
	}{
		{"default-large-entry", 0},
		{"custom-16MiB", 16 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Measure the real wire envelope. Both large values use the same
			// protobuf length widths; all fixture indexes fit in one byte.
			var wireBytes atomic.Int64
			cluster := newInflightCluster(t, tc.target, func(e *Engine) {
				e.dispatchFn = func(ctx context.Context, r dispatchRequest) error {
					m := &r.msg
					if m.GetType() == raftpb.MsgApp && len(m.Entries) == 1 && len(m.Entries[0].Data) > 8<<20 {
						wireBytes.Store(int64(protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(m))))
					}
					return e.transport.Dispatch(ctx, *m)
				}
			})
			a, b, c := cluster.voters(t)
			write := cluster.writer(t, a)
			const calibration = 9 << 20
			sizes := []int{calibration}
			if tc.target == 0 {
				sizes = append(sizes, peersession.TransportMaxMessageSize)
			}
			sizes = append(sizes, len("following"))
			for i, size := range sizes {
				if size == peersession.TransportMaxMessageSize {
					size -= int(wireBytes.Load()) - calibration
				}
				value := bytes.Repeat([]byte("v"), size)
				requireInflightCompatibilityWrite(t, write, i, value)
				index := a.engine.AppliedIndex()
				requireInflightReplicated(t, a, b, c, index)
				entries, err := a.engine.storage.Entries(index, index+1, math.MaxUint64)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				if sizes[i] == peersession.TransportMaxMessageSize {
					require.EqualValues(t, peersession.TransportMaxMessageSize, wireBytes.Load())
				}
				require.Greater(t, len(entries[0].Data), len(value))
				for _, member := range cluster.members {
					got, err := member.store.GetAt(t.Context(), []byte("key"), 9999)
					require.NoError(t, err)
					require.True(t, bytes.Equal(value, got))
				}
				t.Logf("both voters acknowledged index %d, entry payload %d bytes", index, len(entries[0].Data))
			}
		})
	}
}

func TestInflightWindowOpenLimits(t *testing.T) {
	cfg := normalizeLimitConfig(normalizeTimingConfig(OpenConfig{NodeID: 1, MaxSizePerMsg: math.MaxUint64}))
	_, err := newRawNode(cfg, etcdraft.NewMemoryStorage(), 0)
	require.NoError(t, err)
	// Upstream refuses a message target larger than the inflight byte limit.
	// These two opens pin the independent async setting at exactly 128 MiB.
	cfg.MaxSizePerMsg = 128 << 20
	_, err = newStorageRawNode(cfg, etcdraft.NewMemoryStorage(), 0)
	require.NoError(t, err)
	cfg.MaxSizePerMsg++
	require.PanicsWithValue(t, "max inflight bytes must be >= max message size", func() {
		_, _ = newStorageRawNode(cfg, etcdraft.NewMemoryStorage(), 0)
	})
}

func TestSyncInflightTermChangeDuringSave(t *testing.T) {
	var current atomic.Pointer[inflightSchedule]
	var enqueuedTerm atomic.Uint64
	cluster := newInflightCluster(t, 0, func(e *Engine) {
		e.persist = &inflightDisk{e.persist, e.nodeID, &current}
		e.dispatchFn = func(ctx context.Context, r dispatchRequest) error {
			err := e.transport.Dispatch(ctx, r.msg)
			s := current.Load()
			if err == nil && s != nil && e.nodeID == s.c && r.msg.GetTo() == s.b && r.msg.GetType() == raftpb.MsgHeartbeat {
				enqueuedTerm.Store(r.msg.GetTerm())
			}
			return err
		}
	})
	a, b, c := cluster.voters(t)
	write := cluster.writer(t, a)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, write(ctx, 0, []byte("warm")))
	base := a.engine.AppliedIndex()
	requireInflightReplicated(t, a, b, c, base)
	term := a.engine.Status().Term
	s := &inflightSchedule{a: a.peer.NodeID, b: b.peer.NodeID, c: c.peer.NodeID, first: base + 1, saveHeld: true, save: newInflightGate(t)}
	current.Store(s)
	require.NoError(t, write(ctx, 1, []byte("before-transfer")))
	s.save.wait(t)
	transferInflightLeadership(t, ctx, a, c)
	require.Eventually(t, func() bool { return enqueuedTerm.Load() > term && c.engine.State() == raftengine.StateLeader }, 5*time.Second, time.Millisecond)
	require.Equal(t, term, b.engine.Status().Term)
	require.Zero(t, s.saved.Load())
	require.Equal(t, base, b.engine.AppliedIndex())
	s.save.open()
	next, finish := context.WithTimeout(t.Context(), 5*time.Second)
	defer finish()
	require.NoError(t, cluster.writer(t, c)(next, 2, []byte("after-transfer")))
	requireInflightReplicated(t, c, b, a, c.engine.AppliedIndex())
	require.Equal(t, c.engine.Status().Term, b.engine.Status().Term)
}
