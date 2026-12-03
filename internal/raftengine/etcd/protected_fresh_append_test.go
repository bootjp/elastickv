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

func freshFrames(t *testing.T) (*distribution.Engine, [][]byte) {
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
	key := []byte("key")
	for i, start := range []uint64{15, 16, 25, 26} {
		_, err := coord.Dispatch(t.Context(), &kv.OperationGroup[kv.OP]{
			IsTxn: true, StartTS: start, CommitTS: uint64(20 + 5*i),
			ReadKeys: [][]byte{key}, ObservedRouteVersion: kv.EncodeObservedRouteVersion(1),
			Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: fmt.Appendf(nil, "value-%d", i)}},
		})
		require.NoError(t, err)
	}
	require.Len(t, leader.frames, 4)
	return routes, leader.frames
}

func enqueueFreshFrame(t *testing.T, client pb.EtcdRaftClient, index uint64, frame []byte) {
	t.Helper()
	enqueueBatchAppend(t, client, index, func(m *raftpb.Message) {
		m.Entries[0].Data = encodeProposalEnvelope(index, frame)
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
			routes, frames := freshFrames(t)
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
			err := release()
			require.Equal(t, []uint64{2, 3, 4, 5}, indexes)
			require.Zero(t, earlyACKs)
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
				require.Equal(t, encodeProposalEnvelope(index, frames[i]), entry.GetData())
			}
		})
	}
}

func TestProtectedFreshAppendSuffix(t *testing.T) {
	routes, frames := freshFrames(t)
	for _, tc := range []struct {
		name   string
		prefix []byte
		next   []uint64
	}{
		{"fresh", frames[0], []uint64{3, 4, 5}},
		{"control", kv.EncodeCommitTSFenceActivation(), []uint64{3}},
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
	routes, frames := freshFrames(t)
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

// Pause a real, term-changing Ready at commit 1. The protected RPC lane can
// receive all four messages while the owner waits for this earlier Save.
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

func freshHeartbeat(t *testing.T, client pb.EtcdRaftClient, commit uint64) {
	t.Helper()
	message := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(2), Commit: proto.Uint64(commit)}
	wire, err := proto.Marshal(message)
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: wire})
	require.NoError(t, err)
}

func queueFreshDuringSave(t *testing.T, e *Engine, client pb.EtcdRaftClient, gate *appendBatchSaveGate, frames [][]byte) {
	t.Helper()
	// Changing term closes the fixture's native guard. Reopen it only when
	// the normal reconciliation path publishes the durable term-2 prefix.
	guard, ok := e.nativeAdmission.(*recordingAdmission)
	require.True(t, ok)
	e.admissionChanged = func() {} // Use the protected Ready reconciliation path.
	e.recoveredAdmission = func(state RecoveredState) error {
		if state.HardState().GetTerm() != 2 || state.AppliedIndex() != 1 || state.ConfigurationIndex() != 1 {
			return errors.New("unexpected recovered authority")
		}
		guard.mu.Lock()
		defer guard.mu.Unlock()
		guard.suspended = false
		return nil
	}
	prior := &freshHardStateGate{Storage: gate.Storage, entered: make(chan *raftpb.HardState, 1), release: make(chan struct{})}
	e.persist = prior
	freshHeartbeat(t, client, 1)
	handleFreshAppend(t, e)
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
	for i, frame := range frames {
		index := uint64(2 + i)
		enqueueBatchAppend(t, client, index, func(m *raftpb.Message) {
			m.Term, m.Entries[0].Term = proto.Uint64(2), proto.Uint64(2)
			if index > 2 {
				m.LogTerm = proto.Uint64(2)
			}
			m.Entries[0].Data = encodeProposalEnvelope(index, frame)
		})
	}
	require.Len(t, e.protectedStepCh, 4)
	require.Empty(t, e.peerDispatchers[2].normal)
	release()
	e.persist = gate
	close(gate.release)
}

func TestProtectedFreshAppendRecoveryAndApply(t *testing.T) {
	routes, frames := freshFrames(t)
	for _, tc := range []struct {
		name  string
		saves [][]uint64
	}{
		{"single step", [][]uint64{{2}, {3}, {4}, {5}}},
		{"batched", [][]uint64{{2, 3, 4, 5}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, client := appendBatchFixture(t)
			st := storetest.NewPebble(t)
			e.fsm = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
			gate, _ := freshSaveGate(t, e)
			queueFreshDuringSave(t, e, client, gate, frames)
			for _, want := range tc.saves {
				if len(tc.saves) == 1 {
					handleFreshAppend(t, e)
				} else {
					require.True(t, e.handleProtectedStep(<-e.protectedStepCh))
				}
				require.NoError(t, e.drainReady())
				require.Equal(t, want, testutil.Recv(t, gate.entered, time.Second, "missing entry-bearing Save"))
				queue := e.peerDispatchers[2].normal
				require.Len(t, queue, len(want))
				for _, index := range want {
					ack := <-queue
					require.Equal(t, raftpb.MsgAppResp, ack.msg.GetType())
					require.False(t, ack.msg.GetReject())
					require.Equal(t, index, ack.msg.GetIndex())
					require.NoError(t, ack.Close())
				}
			}
			require.EqualValues(t, len(tc.saves), gate.saves.Load())
			require.Empty(t, e.protectedStepCh)
			require.EqualValues(t, 1, e.applied)
			checkFreshApplyResults(t, e, client, st, frames)
		})
	}
}

func checkFreshApplyResults(t *testing.T, e *Engine, client pb.EtcdRaftClient, st store.MVCCStore, frames [][]byte) {
	t.Helper()
	reader, ok := st.(raftengine.AppliedIndexReader)
	require.True(t, ok)
	for i, tc := range []struct {
		conflict bool
		durable  uint64
		value    string
	}{
		{false, 2, "value-0"}, {true, 2, "value-0"}, {false, 4, "value-2"}, {true, 4, "value-2"},
	} {
		index := uint64(i + 2)
		done := make(chan proposalResult, 1)
		e.pendingProposals[index] = proposalRequest{id: index, payloadDigest: sha256.Sum256(frames[i]), done: done}
		freshHeartbeat(t, client, index)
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
		value, err := st.GetAt(t.Context(), []byte("key"), 35)
		require.NoError(t, err)
		require.Equal(t, tc.value, string(value))
	}
}
