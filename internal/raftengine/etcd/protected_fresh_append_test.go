package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/bootjp/elastickv/store/storetest"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Capture exactly what the ordinary sharded coordinator proposes.
type freshFrameLeader struct {
	raftengine.Engine
	frames [][]byte
}

func (*freshFrameLeader) State() raftengine.State            { return raftengine.StateLeader }
func (*freshFrameLeader) Leader() raftengine.LeaderInfo      { return raftengine.LeaderInfo{} }
func (*freshFrameLeader) Status() raftengine.Status          { return raftengine.Status{} }
func (*freshFrameLeader) VerifyLeader(context.Context) error { return nil }
func (l *freshFrameLeader) Propose(_ context.Context, frame []byte) (*raftengine.ProposalResult, error) {
	l.frames = append(l.frames, bytes.Clone(frame))
	return &raftengine.ProposalResult{CommitIndex: uint64(len(l.frames))}, nil
}

type freshProposal struct {
	id      uint64
	payload []byte
}

func freshFrames(t *testing.T) (*distribution.Engine, freshProposal, []freshProposal) {
	t.Helper()
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	leader := &freshFrameLeader{}
	proxy := kv.NewLeaderProxyWithEngine(leader)
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	groups := map[uint64]*kv.ShardGroup{1: {Engine: leader, Txn: proxy, Store: store.NewMVCCStore()}}
	coord := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), kv.NewShardStore(routes, groups))
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	propose := func(id, start, commit uint64, key, value string) freshProposal {
		t.Helper()
		next := len(leader.frames)
		_, err := coord.Dispatch(t.Context(), &kv.OperationGroup[kv.OP]{
			IsTxn: true, StartTS: start, CommitTS: commit,
			ReadKeys: [][]byte{[]byte(key)}, ObservedRouteVersion: kv.EncodeObservedRouteVersion(1),
			Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte(key), Value: []byte(value)}},
		})
		require.NoError(t, err)
		require.Len(t, leader.frames, next+1)
		return freshProposal{id: id, payload: leader.frames[next]}
	}
	prefix := propose(909, 5, 10, "prefix", "prefix-value")
	var frames []freshProposal
	for i, start := range []uint64{15, 16, 25, 26} {
		frames = append(frames, propose(uint64(801-i), start, uint64(20+5*i), "key", fmt.Sprintf("value-%d", i)))
	}
	return routes, prefix, frames
}

func enqueueFreshFrame(t *testing.T, client pb.EtcdRaftClient, index uint64, frame freshProposal) {
	t.Helper()
	enqueueBatchAppend(t, client, index, func(m *raftpb.Message) {
		m.Entries[0].Data = encodeProposalEnvelope(frame.id, frame.payload)
	})
}

func freshSaveGate(t *testing.T, e *Engine) (*appendBatchSaveGate, func() []*raftpb.Entry) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "wal")
	log := zap.NewNop()
	w, err := wal.Create(log, path, nil)
	require.NoError(t, err)
	disk := etcdstorage.NewStorage(log, w, snap.New(log, t.TempDir()))
	closeDisk := sync.OnceFunc(func() { require.NoError(t, disk.Close()) })
	t.Cleanup(closeDisk)
	initial, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.NoError(t, disk.SaveSnap(initial))
	require.NoError(t, disk.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}, nil))
	gate := &appendBatchSaveGate{Storage: disk, entered: make(chan []uint64, 8), release: make(chan struct{})}
	e.persist = gate
	return gate, func() []*raftpb.Entry {
		closeDisk()
		reopened, err := wal.Open(log, path, &walpb.Snapshot{Index: proto.Uint64(1), Term: proto.Uint64(1)})
		require.NoError(t, err)
		defer func() { require.NoError(t, reopened.Close()) }()
		_, state, entries, err := reopened.ReadAll()
		require.NoError(t, err)
		require.EqualValues(t, 1, state.GetCommit())
		return entries
	}
}

func handleFreshAppend(t *testing.T, e *Engine) {
	t.Helper()
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
}

func holdFreshSave(t *testing.T, e *Engine, gate *appendBatchSaveGate) ([]uint64, func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- e.drainReady() }()
	indexes := testutil.Recv(t, gate.entered, 5*time.Second, "Ready did not enter Save")
	return indexes, func() error {
		close(gate.release)
		return testutil.Recv(t, done, 5*time.Second, "Ready did not finish")
	}
}

func TestProtectedFreshAppendDurability(t *testing.T) {
	failure := errors.New("injected Save failure")
	for _, tc := range []appendBatchSaveCase{
		{name: "success", expectedEntries: 4},
		{name: "pre-write", failure: failure},
		{name: "post-write", failure: failure, afterWrite: true, expectedEntries: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes, _, frames := freshFrames(t)
			e, _, client := appendBatchFixture(t)
			e.fsm = kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil, kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
			gate, reopen := freshSaveGate(t, e)
			gate.failure, gate.afterWrite = tc.failure, tc.afterWrite
			for i, frame := range frames {
				enqueueFreshFrame(t, client, uint64(2+i), frame)
			}
			handleFreshAppend(t, e)
			indexes, release := holdFreshSave(t, e, gate)
			earlyACKs := len(e.peerDispatchers[2].normal)
			appliedDuringSave := e.applied
			err := release()
			require.Equal(t, []uint64{2, 3, 4, 5}, indexes)
			require.Zero(t, earlyACKs)
			require.EqualValues(t, 1, appliedDuringSave)
			require.ErrorIs(t, err, tc.failure)
			require.EqualValues(t, 1, gate.saves.Load())
			admission, ok := e.nativeAdmission.(*recordingAdmission)
			require.True(t, ok)
			require.Len(t, admission.checks, 4)
			for _, check := range admission.checks {
				require.Equal(t, raftengine.NativePeerStep, check.Operation)
				require.EqualValues(t, 1, check.SessionGeneration)
			}
			assertProtectedAppendResponses(t, e, tc.failure != nil)
			require.EqualValues(t, 1, e.applied)
			entries := reopen()
			require.Len(t, entries, tc.expectedEntries)
			for i, entry := range entries {
				index := uint64(i + 2)
				require.Equal(t, index, entry.GetIndex())
				require.Equal(t, encodeProposalEnvelope(frames[i].id, frames[i].payload), entry.GetData())
			}
		})
	}
}

func TestProtectedFreshAppendSuffix(t *testing.T) {
	routes, _, frames := freshFrames(t)
	for _, tc := range []struct {
		name   string
		prefix freshProposal
		next   []uint64
	}{
		{"fresh", frames[0], []uint64{3, 4, 5}},
		{"control", freshProposal{id: 910, payload: kv.EncodeCommitTSFenceActivation()}, []uint64{3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, client := appendBatchFixture(t)
			e.fsm = kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil, kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
			gate, _ := freshSaveGate(t, e)
			close(gate.release)
			enqueueFreshFrame(t, client, 2, tc.prefix)
			handleFreshAppend(t, e)
			require.NoError(t, e.drainReady())
			require.Equal(t, []uint64{2}, testutil.Recv(t, gate.entered, time.Second, "missing prefix Save"))
			require.EqualValues(t, 1, e.applied)
			for i, frame := range frames[1:] {
				enqueueFreshFrame(t, client, uint64(3+i), frame)
			}
			handleFreshAppend(t, e)
			require.NoError(t, e.drainReady())
			require.Equal(t, tc.next, testutil.Recv(t, gate.entered, time.Second, "missing suffix extension Save"))
			require.Equal(t, 3-len(tc.next), len(e.protectedStepCh))
		})
	}
}

func TestProtectedFreshAppendRevoked(t *testing.T) {
	routes, _, frames := freshFrames(t)
	e, owner, client := appendBatchFixture(t)
	e.fsm = kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil, kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
	for i, frame := range frames {
		enqueueFreshFrame(t, client, uint64(2+i), frame)
	}
	checks := 0
	e.nativeAdmission = &recordingAdmission{check: func(context.Context, raftengine.NativeRequest) error {
		checks++
		if checks == 2 {
			owner.SuspendGroup(1)
		}
		return nil
	}}
	handleFreshAppend(t, e)
	require.Equal(t, 2, checks)
	require.Len(t, e.protectedStepCh, 2)
	require.NoError(t, e.drainReady())
	queue := e.peerDispatchers[2].normal
	require.Len(t, queue, 1)
	ack := <-queue
	require.Equal(t, raftpb.MsgAppResp, ack.msg.GetType())
	require.EqualValues(t, 2, ack.msg.GetIndex())
	require.NoError(t, ack.Close())
}

// Observe the term change at the WAL boundary, before durable publication.
type freshHardStateGate struct {
	etcdstorage.Storage
	entered chan *raftpb.HardState
	release chan struct{}
}

func (g *freshHardStateGate) Save(state *raftpb.HardState, entries []*raftpb.Entry) error {
	g.entered <- state
	<-g.release
	return g.Storage.Save(state, entries)
}

func freshHeartbeat(t *testing.T, client pb.EtcdRaftClient, term, commit uint64) {
	t.Helper()
	message := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(term), Commit: proto.Uint64(commit)}
	wire, err := proto.Marshal(message)
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: wire})
	require.NoError(t, err)
}

func observeFreshRevocations(t *testing.T, e *Engine, owner *peersession.Owner) *int {
	t.Helper()
	require.Equal(t, raftengine.NativeState{Term: 1, Role: raftengine.StateFollower, LeaderID: 2, ConfigurationIndex: 1}, e.nativeState())
	calls := 0
	e.admissionChanged = func() {
		owner.SuspendGroup(e.groupID)
		calls++
	}
	return &calls
}

func TestProtectedFreshAppendTermChangeRevokesSession(t *testing.T) {
	e, owner, client := appendBatchFixture(t)
	calls := observeFreshRevocations(t, e, owner)
	gate, _ := freshSaveGate(t, e)
	prior := &freshHardStateGate{Storage: gate.Storage, entered: make(chan *raftpb.HardState, 1), release: make(chan struct{})}
	e.persist = prior
	freshHeartbeat(t, client, 2, 1)
	heartbeat := testutil.Recv(t, e.protectedPriorityStepCh, time.Second, "missing term-changing heartbeat")
	require.NoError(t, heartbeat.receipt.Check(t.Context()))
	require.True(t, e.handleProtectedStep(heartbeat))
	done := make(chan error, 1)
	go func() { done <- e.drainReady() }()
	release := sync.OnceFunc(func() {
		close(prior.release)
		require.NoError(t, testutil.Recv(t, done, 5*time.Second, "preceding Save did not finish"))
	})
	defer release()
	state := testutil.Recv(t, prior.entered, 5*time.Second, "preceding Save did not begin")
	require.EqualValues(t, 2, state.GetTerm())
	require.EqualValues(t, 1, state.GetCommit())
	require.Positive(t, *calls)
	probe := &pb.EtcdRaftMessage{Message: peerDecoderWire(t, raftpb.MsgHeartbeat, 2, 1)}
	assertDenied := func() {
		t.Helper()
		// SuspendGroup also closes the transport. Check the original inbound
		// receipt for the admission decision independently of the RPC error.
		require.Equal(t, codes.PermissionDenied, status.Code(heartbeat.receipt.Check(t.Context())))
		_, err := client.Send(t.Context(), probe)
		require.Error(t, err)
		require.Empty(t, e.protectedPriorityStepCh)
	}
	assertDenied()
	release()
	assertDenied()
}

func queueFreshDuringSave(t *testing.T, e *Engine, client pb.EtcdRaftClient, gate *appendBatchSaveGate, prefix freshProposal, frames []freshProposal) {
	t.Helper()
	enqueueFreshFrame(t, client, 2, prefix)
	handleFreshAppend(t, e)
	indexes, finish := holdFreshSave(t, e, gate)
	release := sync.OnceFunc(func() { require.NoError(t, finish()) })
	defer release()
	require.Equal(t, []uint64{2}, indexes)
	for i, frame := range frames {
		enqueueFreshFrame(t, client, uint64(3+i), frame)
	}
	require.Len(t, e.protectedStepCh, 4)
	require.Empty(t, e.peerDispatchers[2].normal)
	require.EqualValues(t, 1, e.applied)
	release()
	require.EqualValues(t, 1, gate.saves.Load())
	checkFreshACKs(t, e, []uint64{2})
}

func checkFreshACKs(t *testing.T, e *Engine, indexes []uint64) {
	t.Helper()
	queue := e.peerDispatchers[2].normal
	require.Len(t, queue, len(indexes))
	for _, index := range indexes {
		ack := <-queue
		require.Equal(t, raftpb.MsgAppResp, ack.msg.GetType())
		require.False(t, ack.msg.GetReject())
		require.Equal(t, index, ack.msg.GetIndex())
		require.NoError(t, ack.Close())
	}
}

func TestProtectedFreshAppendRecoveryAndApply(t *testing.T) {
	routes, prefix, frames := freshFrames(t)
	for _, tc := range []struct {
		name  string
		saves [][]uint64
	}{
		{"single step", [][]uint64{{3}, {4}, {5}, {6}}},
		{"batched", [][]uint64{{3, 4, 5, 6}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, owner, client := appendBatchFixture(t)
			calls := observeFreshRevocations(t, e, owner)
			initial := e.nativeState()
			st := storetest.NewPebble(t)
			e.fsm = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
			require.NoError(t, e.persistStartupAppliedIndex())
			gate, _ := freshSaveGate(t, e)
			queueFreshDuringSave(t, e, client, gate, prefix, frames)
			for _, want := range tc.saves {
				if len(tc.saves) == 1 {
					handleFreshAppend(t, e)
				} else {
					require.True(t, e.handleProtectedStep(<-e.protectedStepCh))
				}
				require.NoError(t, e.drainReady())
				require.Equal(t, want, testutil.Recv(t, gate.entered, time.Second, "missing entry-bearing Save"))
				checkFreshACKs(t, e, want)
			}
			require.EqualValues(t, len(tc.saves), gate.saves.Load()-1)
			require.Empty(t, e.protectedStepCh)
			require.EqualValues(t, 1, e.applied)
			guard, ok := e.nativeAdmission.(*recordingAdmission)
			require.True(t, ok)
			require.Len(t, guard.checks, 5)
			for _, check := range guard.checks {
				require.Equal(t, raftengine.NativePeerStep, check.Operation)
				require.EqualValues(t, 1, check.SessionGeneration)
			}
			checkFreshApplyResults(t, e, client, st, prefix, frames)
			require.Zero(t, *calls)
			require.Equal(t, initial, e.nativeState())
			require.False(t, guard.suspended)
		})
	}
}

func checkFreshApplyResults(t *testing.T, e *Engine, client pb.EtcdRaftClient, st store.MVCCStore, prefix freshProposal, frames []freshProposal) {
	t.Helper()
	reader, ok := st.(raftengine.AppliedIndexReader)
	require.True(t, ok)
	durable, present, err := reader.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 1, durable)
	proposals := append([]freshProposal{prefix}, frames...)
	for _, frame := range proposals {
		e.pendingProposals[frame.id] = proposalRequest{id: frame.id, payloadDigest: sha256.Sum256(frame.payload), done: make(chan proposalResult, 1)}
	}
	for i, tc := range []struct {
		conflict bool
		durable  uint64
		key      string
		value    string
	}{
		{false, 2, "prefix", "prefix-value"},
		{false, 3, "key", "value-0"}, {true, 3, "key", "value-0"}, {false, 5, "key", "value-2"}, {true, 5, "key", "value-2"},
	} {
		index := uint64(i + 2)
		done := e.pendingProposals[proposals[i].id].done
		freshHeartbeat(t, client, 1, index)
		handleFreshAppend(t, e)
		require.NoError(t, e.drainReady())
		result := testutil.Recv(t, done, time.Second, "missing ordered apply result")
		require.NoError(t, result.err)
		require.Equal(t, index, result.result.CommitIndex)
		if tc.conflict {
			err, ok := result.result.Response.(error)
			require.True(t, ok)
			require.ErrorIs(t, err, store.ErrWriteConflict)
		} else {
			require.Nil(t, result.result.Response)
		}
		require.Equal(t, index, e.applied)
		durable, present, err := reader.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, tc.durable, durable)
		value, err := st.GetAt(t.Context(), []byte(tc.key), 35)
		require.NoError(t, err)
		require.Equal(t, tc.value, string(value))
	}
	require.Empty(t, e.pendingProposals)
}
