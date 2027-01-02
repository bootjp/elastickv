package kv

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type redisFenceGCTestNode struct {
	fsm           FSM
	peer          raftengine.Server
	group         *ShardGroup
	legacyProbe   *atomic.Bool
	olderProtocol *atomic.Bool
	holdConf      *atomic.Bool
	backupTracker *ActiveTimestampTracker
}

func TestRedisFenceGCResumesAfterRaftLeaderTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	st := requireRedisFenceGCWorkerStore(t, leader)
	require.NoError(t, stepRedisFenceGCLeader(ctx, leader.group, st, 0))
	activated, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, activated.Sequence)

	keys := seedRedisFenceGCRaftData(t, ctx, leader, activated.ActivatedAt)
	fenceTS := activated.ActivatedAt + 2
	for _, node := range nodes {
		require.Eventually(t, func() bool { return node.group.Store.LastCommitTS() >= fenceTS }, 5*time.Second, 10*time.Millisecond)
		retention, ok := node.group.Store.(store.RetentionController)
		require.True(t, ok)
		retention.SetMinRetainedTS(fenceTS)
	}
	first, needed, err := planRedisFenceGCCommand(ctx, st, activated)
	require.NoError(t, err)
	require.True(t, needed)
	require.Len(t, first.Candidates, store.MaxRedisFenceGCCandidates)
	require.NoError(t, proposeRedisFenceGCCommand(ctx, leader.group, leader.group.Engine.Status().Term, first))
	partial, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.EqualValues(t, store.MaxRedisFenceGCCandidates, partial.Retired)
	require.NotEmpty(t, partial.Cursor)

	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	transfer, ok := leader.group.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, ok)
	require.NoError(t, transfer.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	target = waitRedisFenceGCLeader(t, nodes, target.peer.ID)
	targetStore := requireRedisFenceGCWorkerStore(t, target)
	resumed, err := targetStore.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Equal(t, partial, resumed)
	require.NoError(t, proposeRedisFenceGCCommand(ctx, target.group, target.group.Engine.Status().Term, first))
	retried, err := targetStore.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Equal(t, partial, retried, "replaying an acknowledged batch must not advance or recount it")

	require.NoError(t, stepRedisFenceGCLeader(ctx, target.group, targetStore, 0))
	complete, err := targetStore.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.EqualValues(t, len(keys), complete.Retired)
	require.Equal(t, fenceTS, complete.ReadFloor)
	require.Empty(t, complete.Cursor)

	for _, node := range nodes {
		physical := requireRedisFenceGCWorkerStore(t, node)
		require.Eventually(t, func() bool {
			progress, err := physical.RedisFenceGCProgress(ctx)
			return err == nil && progress.Sequence == complete.Sequence
		}, 5*time.Second, 10*time.Millisecond)
		page, err := physical.PlanRedisFenceGC(ctx, nil, true)
		require.NoError(t, err)
		require.NoError(t, physical.ReclaimRedisFenceGC(ctx, page.Candidates))
		present, err := node.group.Store.CommittedVersionAt(ctx, keys[0], fenceTS)
		require.NoError(t, err)
		require.False(t, present)
		_, err = node.group.Store.GetAt(ctx, keys[0], fenceTS)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		latest, exists, err := node.group.Store.LatestCommitTS(ctx, keys[0])
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, fenceTS, latest, "read-only validation must observe the virtual fence after physical removal")
	}
	staleApply := redisFenceGCTestWrite(t, ctx, target, fenceTS-1, fenceTS+1, [][]byte{keys[0]},
		[]*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("stale-write"), Value: []byte("bad")}})
	require.ErrorIs(t, staleApply, store.ErrWriteConflict)
	require.NoError(t, redisFenceGCTestWrite(t, ctx, target, fenceTS, fenceTS+2, [][]byte{keys[0]},
		[]*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("fresh-write"), Value: []byte("ok")}}))
	retryMeta := &pb.Mutation{Op: pb.Op_PUT, Key: txnMetaPrefixBytes, Value: EncodeTxnMeta(TxnMeta{
		PrimaryKey: keys[0], CommitTS: fenceTS + 3, PrevCommitTS: fenceTS,
	})}
	require.ErrorIs(t, redisFenceGCTestPropose(t, ctx, target, &pb.Request{
		IsTxn: true, Ts: fenceTS, Mutations: []*pb.Mutation{
			retryMeta, {Op: pb.Op_PUT, Key: keys[0], Value: []byte(store.RedisFenceValue)},
		},
	}), ErrTransactionOutcomeUnknown)

	control, err := MarshalTargetStagedReadinessCommand(&pb.TargetStagedReadinessRequest{
		JobId: 7, MigrationJobId: 7, RouteStart: []byte("m"), ExpectedCutoverVersion: 2,
		Armed: true, SourceWriteFence: true, SourceReadFence: true, MinWriteTsExclusive: fenceTS + 3, RetentionPinTs: 1,
	})
	require.NoError(t, err)
	result, err := target.group.Engine.Propose(ctx, control)
	require.NoError(t, err)
	verdict, ok := result.Response.(error)
	require.True(t, ok, "unexpected response %T", result.Response)
	require.ErrorIs(t, verdict, ErrRedisFenceMigrationFloor, "old cutover coordinator omitted the floor")

}

func TestRedisFenceGCWaitsForMixedVersionReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	st := requireRedisFenceGCWorkerStore(t, leader)
	old := nodes[0]
	if old == leader {
		old = nodes[1]
	}
	old.legacyProbe.Store(true)
	require.ErrorContains(t, stepRedisFenceGCLeader(ctx, leader.group, st, 1), "legacy Raft peer")
	progress, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Zero(t, progress.Sequence, "mixed version must not activate GC")

	old.legacyProbe.Store(false)
	require.Eventually(t, func() bool {
		return stepRedisFenceGCLeader(ctx, leader.group, st, 1) == nil
	}, 5*time.Second, 10*time.Millisecond)
	progress, err = st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, progress.Sequence)
	keys := seedRedisFenceGCRaftData(t, ctx, leader, progress.ActivatedAt)
	ts := progress.ActivatedAt + 2
	retention, ok := leader.group.Store.(store.RetentionController)
	require.True(t, ok)
	retention.SetMinRetainedTS(ts)

	old.olderProtocol.Store(true)
	require.ErrorContains(t, stepRedisFenceGCLeader(ctx, leader.group, st, 1), "older internal record GC protocol")
	waiting, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Equal(t, progress, waiting, "mixed version must not commit a destructive batch")
	for _, key := range keys {
		value, err := leader.group.Store.GetAt(ctx, key, ts)
		require.NoError(t, err)
		require.Equal(t, []byte(store.RedisFenceValue), value)
	}

	old.olderProtocol.Store(false)
	require.NoError(t, stepRedisFenceGCLeader(ctx, leader.group, st, 1))
	resumed, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Positive(t, resumed.Retired)
	page, err := st.PlanRedisFenceGC(ctx, nil, true)
	require.NoError(t, err)
	require.NotEmpty(t, page.Candidates)

	old.legacyProbe.Store(true)
	require.ErrorContains(t, reclaimRedisFenceGCPage(ctx, leader.group, st, page), "legacy Raft peer")
	found, err := leader.group.Store.CommittedVersionAt(ctx, page.Candidates[0].Key, ts)
	require.NoError(t, err)
	require.True(t, found, "mixed version must not physically remove retired versions")
	old.legacyProbe.Store(false)
	require.NoError(t, reclaimRedisFenceGCPage(ctx, leader.group, st, page))
	found, err = leader.group.Store.CommittedVersionAt(ctx, page.Candidates[0].Key, ts)
	require.NoError(t, err)
	require.False(t, found)
}

func TestRedisFenceGCDoesNotBlockLegacyBackupPin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	st := requireRedisFenceGCWorkerStore(t, leader)
	require.Eventually(t, func() bool {
		return stepRedisFenceGCLeader(ctx, leader.group, st, 0) == nil
	}, 5*time.Second, 10*time.Millisecond)
	progress, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.NotZero(t, progress.Sequence)

	ts := leader.group.Store.LastCommitTS()
	pin := BackupPinEntry{PinID: BackupPinID{1}, ReadTS: ts, Deadline: time.Now().Add(time.Minute)}
	result, err := leader.group.Engine.Propose(ctx, EncodeBackupPinEntry(pin))
	require.NoError(t, err)
	require.Nil(t, result.Response)
	require.Equal(t, ts, leader.backupTracker.OldestBackupForGroup(1))
	result, err = leader.group.Engine.Propose(ctx, EncodeBackupReleaseEntry(BackupReleaseEntry{PinID: pin.PinID}))
	require.NoError(t, err)
	require.Nil(t, result.Response)
	require.Zero(t, leader.backupTracker.OldestBackupForGroup(1))
}

func seedRedisFenceGCRaftData(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, start uint64) [][]byte {
	t.Helper()
	keys := make([][]byte, store.MaxRedisFenceGCCandidates+4)
	mutations := make([]*pb.Mutation, len(keys))
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "!redis|txn-wide-list|%04d", i)
		mutations[i] = &pb.Mutation{Op: pb.Op_PUT, Key: keys[i], Value: []byte(store.RedisFenceValue)}
	}
	require.NoError(t, redisFenceGCTestWrite(t, ctx, node, start, start+2, nil, mutations))
	return keys
}

func redisFenceGCTestWrite(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, start, commit uint64, reads [][]byte, mutations []*pb.Mutation) error {
	t.Helper()
	meta := txnMetaMutation(mutations[0].Key, commit)
	return redisFenceGCTestPropose(t, ctx, node, &pb.Request{
		IsTxn: true, Phase: pb.Phase_NONE, Ts: start, ReadKeys: reads,
		Mutations: append([]*pb.Mutation{meta}, mutations...),
	})
}

func redisFenceGCTestPropose(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, req *pb.Request) error {
	t.Helper()
	raw, err := marshalRaftCommand([]*pb.Request{req})
	require.NoError(t, err)
	result, err := node.group.Engine.Propose(ctx, raw)
	require.NoError(t, err)
	if result.Response == nil {
		return nil
	}
	applyErr, ok := result.Response.(error)
	require.True(t, ok, "unexpected response %T", result.Response)
	return applyErr
}

func newRedisFenceGCTestCluster(t *testing.T) []*redisFenceGCTestNode {
	t.Helper()
	return newRedisFenceGCTestClusterForGroup(t, 1)
}

func newRedisFenceGCTestClusterForGroup(t *testing.T, groupID uint64) []*redisFenceGCTestNode {
	t.Helper()
	return newFenceTestCluster(t, groupID, nil)
}

func newFenceTestCluster(t *testing.T, groupID uint64, setup func(string)) []*redisFenceGCTestNode {
	t.Helper()
	const replicas = 3
	// These tests exercise explicit transfers and membership changes. Allow
	// CI scheduler and fsync delays without losing the quorum between steps.
	const heartbeatTicks, electionTicks = 3, 150
	factory := etcdraftengine.NewFactory(etcdraftengine.FactoryConfig{
		TickInterval: testSingleRaftTickInterval, HeartbeatTick: heartbeatTicks, ElectionTick: electionTicks,
		MaxSizePerMsg: testSingleRaftMaxSizePerMsg, MaxInflightMsg: testSingleRaftMaxInflight,
	})
	peers := make([]raftengine.Server, replicas)
	listeners := make([]net.Listener, replicas)
	var lc net.ListenConfig
	for i := range peers {
		listener, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		listeners[i] = listener
		peers[i] = raftengine.Server{ID: fmt.Sprintf("gc-voter-%d", i), Address: listener.Addr().String()}
	}
	nodes := make([]*redisFenceGCTestNode, 0, replicas)
	for i, peer := range peers {
		dir := t.TempDir()
		if setup != nil {
			setup(filepath.Join(dir, "raft"))
		}
		st, err := store.NewPebbleStore(filepath.Join(dir, "pebble"))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		_, err = distribution.NewCatalogStore(st).Save(t.Context(), 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: groupID}})
		require.NoError(t, err)
		tracker := NewActiveTimestampTracker()
		t.Cleanup(tracker.Close)
		fsm := NewKvFSMWithHLCAndTracker(st, nil, tracker, WithRouteHistory(nil, groupID))
		rt, err := factory.Create(raftengine.FactoryConfig{
			GroupID: groupID, LocalID: peer.ID, LocalAddress: peer.Address,
			DataDir: filepath.Join(dir, "raft"), StateMachine: fsm, Peers: peers, Bootstrap: true,
		})
		require.NoError(t, err)
		legacy := new(atomic.Bool)
		olderProtocol := new(atomic.Bool)
		holdConf := new(atomic.Bool)
		options := slices.Clone(rt.ServerOptions)
		options = append(options, grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if info.FullMethod == pb.EtcdRaft_ObserveRedisFenceGC_FullMethodName {
				if err := redisFenceGCLegacyProbeError(req, legacy.Load(), olderProtocol.Load()); err != nil {
					return nil, err
				}
			}
			if holdConf.Load() && info.FullMethod == pb.EtcdRaft_Send_FullMethodName && redisFenceGCContainsConfChange(req) {
				return nil, status.Error(codes.Unavailable, "test is holding Raft ConfChange replication")
			}
			return next(ctx, req)
		}))
		server := grpc.NewServer(options...)
		rt.RegisterTransport(server)
		go func() { _ = server.Serve(listeners[i]) }()
		t.Cleanup(func() {
			require.NoError(t, rt.Engine.Close())
			server.Stop()
			require.NoError(t, rt.Close())
		})
		nodes = append(nodes, &redisFenceGCTestNode{fsm: fsm, peer: peer, group: &ShardGroup{Engine: rt.Engine, Store: st}, legacyProbe: legacy, olderProtocol: olderProtocol, holdConf: holdConf, backupTracker: tracker})
	}
	return nodes
}

func redisFenceGCLegacyProbeError(req any, legacy, olderProtocol bool) error {
	if legacy {
		return status.Error(codes.Unimplemented, "legacy Raft peer")
	}
	const previousGCProtocol = 6
	if probe, ok := req.(*pb.EtcdRaftRedisFenceGCProbe); ok && olderProtocol && probe.GetProtocol() != previousGCProtocol {
		return status.Error(codes.FailedPrecondition, "older internal record GC protocol")
	}
	return nil
}

func redisFenceGCContainsConfChange(req any) bool {
	wire, ok := req.(*pb.EtcdRaftMessage)
	if !ok {
		return false
	}
	var msg raftpb.Message
	if proto.Unmarshal(wire.GetMessage(), &msg) != nil {
		return false
	}
	return slices.ContainsFunc(msg.GetEntries(), func(entry *raftpb.Entry) bool {
		return entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2
	})
}

func waitRedisFenceGCLeader(t *testing.T, nodes []*redisFenceGCTestNode, id string) *redisFenceGCTestNode {
	t.Helper()
	var leader *redisFenceGCTestNode
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			if id != "" && id != node.peer.ID {
				continue
			}
			if redisFenceGCQuorumReady(t.Context(), nodes, node) {
				leader = node
				return true
			}
		}
		return false
	}, 7*time.Second, 10*time.Millisecond)
	return leader
}

func redisFenceGCQuorumReady(ctx context.Context, nodes []*redisFenceGCTestNode, node *redisFenceGCTestNode) bool {
	engine := node.group.Engine
	before := engine.Status()
	if !lockResolverRaftReady(engine) || !redisFenceGCTestMembersCaughtUp(nodes, before) {
		return false
	}
	readCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	index, err := engine.LinearizableRead(readCtx)
	after := engine.Status()
	return err == nil && index > 0 && after.State == raftengine.StateLeader &&
		after.Term == before.Term && after.ConfigurationIndex == before.ConfigurationIndex
}

func redisFenceGCTestMembersCaughtUp(nodes []*redisFenceGCTestNode, leader raftengine.Status) bool {
	for _, node := range nodes {
		view := node.group.Engine.Status()
		if view.Term != leader.Term || view.ConfigurationIndex != leader.ConfigurationIndex ||
			view.AppliedIndex < view.ConfigurationIndex {
			return false
		}
	}
	return true
}

func requireRedisFenceGCWorkerStore(t *testing.T, node *redisFenceGCTestNode) redisFenceGCWorkerStore {
	t.Helper()
	st, ok := node.group.Store.(redisFenceGCWorkerStore)
	require.True(t, ok)
	return st
}

func TestProtectedGroupRejectsLegacyRedisFenceGC(t *testing.T) {
	t.Parallel()
	f := &kvFSM{raftBootstrapIdentity: raftbootstrap.Identity{Group: 2}}
	for _, byOwnership := range []bool{false, true} {
		for _, drain := range []bool{false, true} {
			require.ErrorIs(t, f.verifyRedisFenceGCAdmission(t.Context(), byOwnership, drain), ErrRedisFenceGCUnsafe)
		}
	}
}
