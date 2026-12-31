package adapter

import (
	"context"
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type ownedPrepareFollower struct {
	raftengine.Engine
	address string
}

func (ownedPrepareFollower) State() raftengine.State { return raftengine.StateFollower }
func (ownedPrepareFollower) RequiresTxnOwners() bool { return true }
func (e ownedPrepareFollower) Status() raftengine.Status {
	return raftengine.Status{Leader: e.Leader()}
}

func (e ownedPrepareFollower) Leader() raftengine.LeaderInfo {
	return raftengine.LeaderInfo{ID: "2", Address: e.address}
}

type ownedPrepareRecorder struct {
	forwardObserverTxn
}

func (r *ownedPrepareRecorder) Commit(_ context.Context, reqs []*pb.Request) (*kv.TransactionResponse, error) {
	r.reqs = reqs
	return nil, store.ErrWriteConflict
}

type indexedOwnerFSM interface {
	kv.FSM
	SetApplyIndex(uint64)
}

type ownedPrepareProposer struct {
	mu             sync.Mutex
	fsm            indexedOwnerFSM
	index          uint64
	admissionStale atomic.Bool
}

func (p *ownedPrepareProposer) Propose(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
	if p.admissionStale.Load() {
		return nil, errors.Mark(kv.ErrTxnOwnerInactive, raftengine.ErrProposalAdmissionRejected)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.index++
	p.fsm.SetApplyIndex(p.index)
	return &raftengine.ProposalResult{CommitIndex: p.index, Response: p.fsm.Apply(data)}, nil
}

func (p *ownedPrepareProposer) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return p.Propose(ctx, data)
}

func TestTxnOwnerForwardedPrimaryConflict(t *testing.T) {
	const primaryGroup = 2
	ctx := t.Context()
	routes := distribution.NewEngine()
	routes.UpdateRoute([]byte("a"), []byte("m"), 1)
	routes.UpdateRoute([]byte("m"), nil, primaryGroup)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	follower := ownedPrepareFollower{address: listener.Addr().String()}

	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	marker := binary.BigEndian.AppendUint64([]byte(raftengine.TxnOwnerActivationFrame), primaryGroup)
	marker = append(marker, make([]byte, 32)...)
	control := testutil.RequireType[store.ReplicatedControlStore](t, st)
	_, err = control.ApplyReplicatedControlState(ctx, []byte(store.ReplicatedControlPrefix+"txn-prepare-owner-v1"), marker, 1)
	require.NoError(t, err)
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, primaryGroup))
	proposer := &ownedPrepareProposer{index: 1, fsm: testutil.RequireType[indexedOwnerFSM](t, fsm)}
	txn := kv.NewTransactionWithProposer(proposer)
	t.Cleanup(txn.Close)

	var dropReply atomic.Bool
	var lostReplyCalls atomic.Int32
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		reply, err := handler(ctx, req)
		if err == nil && dropReply.Load() {
			lostReplyCalls.Add(1)
			return nil, status.Error(codes.Unavailable, "reply lost after apply")
		}
		return reply, err
	}))
	pb.RegisterInternalServer(srv, NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil))
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)

	proxy := kv.NewLeaderProxyWithEngine(follower)
	require.NoError(t, proxy.SetInternalGRPCDialOptions(func(string) ([]grpc.DialOption, error) {
		return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
	}))
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })

	secondary := &forwardObserverTxn{}
	winner := &ownedPrepareRecorder{}
	groups := map[uint64]*kv.ShardGroup{
		1:            {Engine: follower, Txn: secondary},
		primaryGroup: {Engine: follower, Txn: winner},
	}
	coord := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), nil)
	request := func(value string) *kv.OperationGroup[kv.OP] {
		return &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: 10, CommitTS: 30, PrimaryKey: []byte("z"),
			Elems: []*kv.Elem[kv.OP]{
				{Op: kv.Put, Key: []byte("a"), Value: []byte(value)},
				{Op: kv.Put, Key: []byte("n"), Value: []byte(value)},
				{Op: kv.Put, Key: []byte("z"), Value: []byte(value)},
			}}
	}
	_, err = coord.Dispatch(ctx, request("winner"))
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.Len(t, winner.reqs, 1)

	proposer.admissionStale.Store(true)
	_, err = proxy.Commit(ctx, winner.reqs)
	require.ErrorIs(t, err, kv.ErrTxnOwnerInactive)
	require.True(t, kv.IsOwnerPrepareNotSubmitted(err))
	proposer.admissionStale.Store(false)
	_, err = proxy.Commit(ctx, winner.reqs)
	require.NoError(t, err)

	groups[primaryGroup] = &kv.ShardGroup{Engine: follower, Txn: proxy}
	loser := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), nil)
	_, err = loser.Dispatch(ctx, request("loser"))
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.NotErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
	require.Empty(t, secondary.reqs)
	_, err = proxy.Commit(ctx, winner.reqs)
	require.NoError(t, err, "the winning owner can replay its still-prepared primary")

	dropReply.Store(true)
	_, err = proxy.Commit(ctx, winner.reqs)
	require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
	require.EqualValues(t, 1, lostReplyCalls.Load())
	dropReply.Store(false)

	meta, err := kv.DecodeTxnMetaForLeaderStamp(winner.reqs[0])
	require.NoError(t, err)
	meta.OwnerManifest = nil
	meta.LockTTLms = 0
	meta.PrepareCommitTS = 0
	commit := &pb.Request{IsTxn: true, Phase: pb.Phase_COMMIT, Ts: 10, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(meta)},
		{Op: pb.Op_PUT, Key: []byte("n")},
		{Op: pb.Op_PUT, Key: []byte("z")},
	}}
	_, err = proxy.Commit(ctx, []*pb.Request{commit})
	require.NoError(t, err)
	value, err := st.GetAt(ctx, []byte("z"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("winner"), value)

	late := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), nil)
	_, err = late.Dispatch(ctx, request("late contender"))
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.NotErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
	require.Empty(t, secondary.reqs)
	_, err = proxy.Commit(ctx, winner.reqs)
	require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown, "the same owner may be retrying a request that already applied")
}
