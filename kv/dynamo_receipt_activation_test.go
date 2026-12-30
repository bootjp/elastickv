package kv

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func requireDynamoTestDir(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	require.NoError(t, raftbootstrap.NewStore(dir).RequireDynamoReceipts(nil))
}

func TestDynamoReceiptQuorumAndChange(t *testing.T) {
	const gid = 7
	nodes := newFenceTestCluster(t, gid, func(dir string) { requireDynamoTestDir(t, dir) })
	leader := waitRedisFenceGCLeader(t, nodes, "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := leader.group
	require.True(t, g.RequiresDynamoItemReceipts())
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	data, err := marshalDynamoItemFrame(itemReceiptRequest(key, 10, 20, 0, "ours"))
	require.NoError(t, err)
	assertInactive := func() {
		t.Helper()
		_, err := g.Engine.Propose(ctx, data)
		require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	}
	assertInactive()
	ready := func(context.Context, string) error { return nil }
	missing := func(context.Context, string, uint64, uint64) error { return context.DeadlineExceeded }
	require.ErrorIs(t, g.activateDynamoReceipts(ctx, missing), ErrDynamoReceiptInactive)
	require.NoError(t, g.activateAttempts(ctx, ready))
	require.ErrorIs(t, g.activateDynamoReceipts(ctx, missing), context.DeadlineExceeded)
	assertInactive()
	checkV4WhileItemReceiptsPending(t, ctx, g, "other", 1, 2)

	n, _, ok := g.attemptCut()
	require.True(t, ok)
	marker := dynamoActivationMarker(gid, n)
	// Knowing the marker and the configuration cannot replace a capability probe.
	_, err = g.Engine.Propose(raftengine.WithProposalConfigurationFence(ctx, n.Index), marker)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	peers := map[string]uint64{}
	for _, node := range nodes {
		peers[node.peer.Address] = raftengine.DeriveNodeID(node.peer.ID)
	}
	probed := map[string]uint64{}
	require.NoError(t, g.activateDynamoReceipts(ctx, func(_ context.Context, addr string, group, id uint64) error {
		require.Equal(t, uint64(gid), group)
		probed[addr] = id
		return nil
	}))
	require.Equal(t, peers, probed)
	for _, node := range nodes {
		require.Eventually(t, func() bool { return requireDynamoActivation(ctx, node.group.Store, gid, &n) == nil }, 5*time.Second, 10*time.Millisecond)
	}
	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	transfer, ok := g.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, ok)
	require.NoError(t, transfer.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	g = waitRedisFenceGCLeader(t, nodes, target.peer.ID).group
	require.NoError(t, g.activateDynamoReceipts(ctx, missing), "a leader transfer alone retains the prior proof")
	result, err := g.Engine.Propose(ctx, data)
	require.NoError(t, err)
	require.Nil(t, result.Response)
	value, err := g.Store.GetAt(ctx, key, 20)
	require.NoError(t, err)
	require.Equal(t, []byte("ours"), value)
	checkDynamoLearnerFences(t, ctx, g, n, data)
}

func checkV4WhileItemReceiptsPending(t *testing.T, ctx context.Context, g *ShardGroup, table string, start, commit uint64) {
	t.Helper()
	key := []byte(DynamoItemPrefix + table + "|1|a\x00\x01")
	req := onePhaseReq(start, commit, 0, key, []byte("v4"))
	payload, err := marshalAdmittedRaftCommand(ctx, []*pb.Request{req}, false)
	require.NoError(t, err)
	result, err := g.Engine.Propose(ctx, payload)
	require.NoError(t, err)
	require.Nil(t, result.Response)
	meta, err := DecodeTxnMeta(req.Mutations[0].Value)
	require.NoError(t, err)
	value, err := g.Store.GetAt(ctx, key, commit)
	require.NoError(t, err)
	require.Equal(t, []byte("v4"), value)
	found, err := txnReceiptAtKey(ctx, g.Store, meta.AttemptID, commit, meta.attemptReceiptKey())
	require.NoError(t, err)
	require.True(t, found)
}

func checkDynamoLearnerFences(t *testing.T, ctx context.Context, g *ShardGroup, old raftengine.NativeConfiguration, data []byte) {
	t.Helper()
	admin, ok := g.Engine.(interface {
		AddLearner(context.Context, string, string, uint64) (uint64, error)
	})
	require.True(t, ok)
	_, err := admin.AddLearner(ctx, "waiting", "127.0.0.1:1", old.Index)
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, data)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	routes := distribution.NewEngine()
	gid := g.attemptGroupID()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 1, GroupID: gid}})
	shards := NewShardStore(routes, map[uint64]*ShardGroup{gid: g})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	active, err := shards.DynamoItemReceiptsActive(ctx, key)
	require.False(t, active)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive, "a stale certificate does not reopen the table format")
	require.NoError(t, g.activateAttempts(ctx, func(context.Context, string) error { return nil }))
	checkV4WhileItemReceiptsPending(t, ctx, g, "recertification", 21, 22)
	n, _, ok := g.attemptCut()
	require.True(t, ok)
	require.NotEqual(t, n.Index, old.Index)
	require.Len(t, n.Learners, 1)
	var probes int
	err = g.activateDynamoReceipts(ctx, func(_ context.Context, _ string, _, id uint64) error {
		probes++
		if id == n.Learners[0] {
			return context.DeadlineExceeded
		}
		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 4, probes)
	_, err = g.Engine.Propose(ctx, data)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	// A stale private proof must not be reusable at a newer cut.
	stale := dynamoActivationMarker(g.attemptGroupID(), old)
	proof := context.WithValue(raftengine.WithProposalConfigurationFence(ctx, n.Index), dynamoReceiptProofKey{}, stale)
	_, err = g.Engine.Propose(proof, stale)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	require.NoError(t, g.activateDynamoReceipts(ctx, func(context.Context, string, uint64, uint64) error { return nil }))
	require.NoError(t, requireDynamoActivation(ctx, g.Store, g.attemptGroupID(), &n))
	active, err = shards.DynamoItemReceiptsActive(ctx, key)
	require.NoError(t, err)
	require.True(t, active)
	require.ErrorIs(t, requireDynamoActivation(ctx, g.Store, g.attemptGroupID(), &old), ErrDynamoReceiptInactive)
}

type receiptRouteEngine struct {
	role raftengine.State
	raftengine.Engine
	conf raftengine.NativeConfiguration
}

func (e *receiptRouteEngine) AppliedIndex() uint64           { return 20 }
func (e *receiptRouteEngine) State() raftengine.State        { return e.role }
func (*receiptRouteEngine) RequiresDynamoItemReceipts() bool { return true }
func (*receiptRouteEngine) AttemptGroupID() uint64           { return 7 }
func (e *receiptRouteEngine) NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool) {
	return e.conf, 1, true
}

type receiptRouteStore struct {
	prior []byte
	store.MVCCStore
	store.RaftControlMetadataStore
	marker []byte
}

func (s *receiptRouteStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if bytes.Equal(key, attemptControlKey) {
		return s.prior, nil
	}
	if bytes.Equal(key, dynamoReceiptControlKey) {
		return s.marker, nil
	}
	return s.MVCCStore.GetAt(ctx, key, ts)
}

func checkDynamoReceiptRoute(t *testing.T, st store.MVCCStore, conf raftengine.NativeConfiguration) {
	t.Helper()
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	_, _, err := store.ReadRoutePolicy(t.Context(), meta)
	require.NoError(t, err)
	wrapped := &receiptRouteStore{MVCCStore: st, RaftControlMetadataStore: meta, marker: dynamoActivationMarker(7, conf)}
	g := &ShardGroup{Engine: &receiptRouteEngine{role: raftengine.StateLeader, conf: conf}, Store: wrapped}
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	for _, floor := range []uint64{0, 15} {
		routes := distribution.NewEngine()
		applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7, MinWriteTSExclusive: floor}})
		shards := NewShardStore(routes, map[uint64]*ShardGroup{7: g})
		wrapped.prior = attemptMarker(7, conf)
		wrapped.marker = dynamoActivationMarker(7, conf)
		require.NoError(t, g.CheckTxnAttempt(t.Context()))
		active, err := shards.DynamoItemReceiptsActive(t.Context(), key)
		require.NoError(t, err)
		require.Equal(t, floor == 0, active, "write floor %d", floor)
		prior := conf
		prior.Index++
		wrapped.marker = dynamoActivationMarker(7, prior)
		active, err = shards.DynamoItemReceiptsActive(t.Context(), key)
		require.False(t, active)
		if floor == 0 {
			require.ErrorIs(t, err, ErrDynamoReceiptInactive)
		} else {
			require.NoError(t, err)
		}
		follower := &receiptRouteEngine{role: raftengine.StateFollower, conf: prior}
		g.Engine = follower
		g.leaderRead = func(context.Context) (leaseReadResult, error) {
			return leaseReadResult{appliedIndex: 20}, nil
		}
		wrapped.marker = dynamoActivationMarker(7, conf)
		forward, err := shards.CanForwardDynamoItemReceipt(t.Context(), key)
		require.NoError(t, err)
		require.Equal(t, floor == 0, forward, "recovered follower with write floor %d", floor)
		g.Engine = &receiptRouteEngine{role: raftengine.StateLeader, conf: conf}
	}
}

type legacyReceiptRouteEngine struct{ *receiptRouteEngine }

func (*legacyReceiptRouteEngine) RequiresDynamoItemReceipts() bool { return false }

func TestDynamoReceiptDefaultOffFollowerKeepsV4AtRecoveredCut(t *testing.T) {
	prior := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{7, 8, 9}}
	st := &receiptRouteStore{MVCCStore: store.NewMVCCStore(), prior: attemptMarker(7, prior)}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &legacyReceiptRouteEngine{receiptRouteEngine: &receiptRouteEngine{role: raftengine.StateFollower, conf: prior}}
	engine.conf.Index = 20
	ownerIndex := uint64(20)
	var readErr error
	group := &ShardGroup{Store: st, Engine: engine, leaderRead: func(context.Context) (leaseReadResult, error) {
		return leaseReadResult{appliedIndex: ownerIndex}, readErr
	}}
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7}})
	shards := NewShardStore(routes, map[uint64]*ShardGroup{7: group})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	forward, err := shards.CanForwardDynamoTableReceipt(t.Context(), key)
	require.NoError(t, err)
	require.True(t, forward)

	readErr = context.DeadlineExceeded
	forward, err = shards.CanForwardDynamoTableReceipt(t.Context(), key)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	require.False(t, forward)

	readErr = nil
	ownerIndex = 21
	forward, err = shards.CanForwardDynamoTableReceipt(t.Context(), key)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	require.False(t, forward)
}

func TestDynamoReceiptUncertifiedFollowerUsesLegacyWithoutReadFence(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &receiptRouteEngine{role: raftengine.StateFollower}
	group := &ShardGroup{Store: st, Engine: engine, leaderRead: func(context.Context) (leaseReadResult, error) {
		t.Fatal("the legacy path must not wait for a second read fence")
		return leaseReadResult{}, nil
	}}
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7}})
	shards := NewShardStore(routes, map[uint64]*ShardGroup{7: group})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	forward, err := shards.CanForwardDynamoTableReceipt(t.Context(), key)
	require.NoError(t, err)
	require.False(t, forward)
}

func TestDynamoReceiptFollowerSnapshotCut(t *testing.T) {
	ctx := t.Context()
	n := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{7, 8, 9}}
	st := &receiptRouteStore{MVCCStore: store.NewMVCCStore(), marker: dynamoActivationMarker(7, n), prior: attemptMarker(7, n)}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &receiptRouteEngine{role: raftengine.StateFollower, conf: n}
	engine.conf.Index = 20
	ownerIndex := uint64(20)
	var readErr error
	g := &ShardGroup{Store: st, Engine: engine, leaderRead: func(context.Context) (leaseReadResult, error) {
		return leaseReadResult{appliedIndex: ownerIndex}, readErr
	}}
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7}})
	shards := NewShardStore(routes, map[uint64]*ShardGroup{7: g})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	require.ErrorIs(t, g.CheckTxnAttempt(ctx), ErrTxnAttemptInactive)
	canKeepV4, err := shards.CanForwardDynamoTableReceipt(ctx, key)
	require.NoError(t, err)
	require.True(t, canKeepV4)

	ok, err := shards.CanForwardDynamoItemReceipt(ctx, key)
	require.NoError(t, err)
	require.True(t, ok)

	readErr = context.DeadlineExceeded
	ok, err = shards.CanForwardDynamoItemReceipt(ctx, key)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	require.False(t, ok)

	readErr = nil
	ownerIndex = 21
	ok, err = shards.CanForwardDynamoItemReceipt(ctx, key)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	require.False(t, ok)
	ownerIndex = 20

	engine.role = raftengine.StateLeader
	ok, err = shards.CanForwardDynamoItemReceipt(ctx, key)
	require.NoError(t, err)
	require.False(t, ok)
	_, err = shards.DynamoItemReceiptsActive(ctx, key)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	engine.role = raftengine.StateFollower
	st.prior = attemptMarker(7, engine.conf)
	ok, err = shards.CanForwardDynamoItemReceipt(ctx, key)
	require.NoError(t, err)
	require.False(t, ok)
}

type receiptFenceEngine struct {
	*receiptRouteEngine
	readErr        error
	term, proposed uint64
}

func (e *receiptFenceEngine) LinearizableRead(context.Context) (uint64, error) { return 20, e.readErr }
func (e *receiptFenceEngine) NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool) {
	return e.conf, e.term, true
}
func (e *receiptFenceEngine) ProposeIfTerm(_ context.Context, term uint64, _ []byte) (*raftengine.ProposalResult, error) {
	e.proposed = term
	if term != e.term {
		return nil, raftengine.ErrStaleAdmissionTerm
	}
	return &raftengine.ProposalResult{}, nil
}

func TestDynamoReceiptActivationTermChange(t *testing.T) {
	ctx := t.Context()
	n := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{7}, Members: []raftengine.NativeConfigurationMember{{ID: 7, Address: "member"}}}
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, st.PutAt(ctx, attemptControlKey, attemptMarker(7, n), 10, 0))
	engine := &receiptFenceEngine{receiptRouteEngine: &receiptRouteEngine{role: raftengine.StateLeader, conf: n}, term: 3}
	g := &ShardGroup{Store: st, Engine: engine}
	err := g.activateDynamoReceipts(ctx, func(context.Context, string, uint64, uint64) error { engine.term += 2; return nil })
	require.ErrorIs(t, err, raftengine.ErrStaleAdmissionTerm)
	require.Equal(t, uint64(3), engine.proposed)
	marker, err := readDynamoActivation(ctx, st, 7)
	require.NoError(t, err)
	require.Nil(t, marker)
}

func TestDynamoReceiptFollowerReadFence(t *testing.T) {
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &receiptFenceEngine{receiptRouteEngine: &receiptRouteEngine{role: raftengine.StateFollower}, readErr: context.DeadlineExceeded}
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7}})
	g := &ShardGroup{Store: st, Engine: engine}
	g.leaderRead = func(context.Context) (leaseReadResult, error) { return leaseReadResult{}, context.DeadlineExceeded }
	shards := NewShardStore(routes, map[uint64]*ShardGroup{7: g})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, PrimaryKey: key, DynamoItemReceipt: true, ObservedRouteVersion: EncodeObservedRouteVersion(shards.ReadFenceRouteVersion()), TxnAttemptID: []byte("original-attempt"), Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("ours")}}}
	receipt, err := TxnMeta{PrimaryKey: key, AttemptID: req.TxnAttemptID, DynamoItemReceipt: true, CommitTS: 20}.AttemptReceiptMutation()
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 20, 0))
	found, err := ResolveDynamoAttempt(ctx, shards, req, nil)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.False(t, found)

	g.leaderRead = func(context.Context) (leaseReadResult, error) { return leaseReadResult{appliedIndex: 21}, nil }
	wait, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	found, err = ResolveDynamoAttempt(wait, shards, req, nil)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.False(t, found, "local receipt is behind the healthy owner's read index")

	g.leaderRead = func(context.Context) (leaseReadResult, error) { return leaseReadResult{appliedIndex: 20}, nil }
	found, err = ResolveDynamoAttempt(ctx, shards, req, nil)
	require.NoError(t, err)
	require.True(t, found)
}

func TestDynamoReceiptFormatWaitsForOwnerCut(t *testing.T) {
	ctx := t.Context()
	n := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{7}}
	st := &receiptRouteStore{MVCCStore: store.NewMVCCStore(), prior: attemptMarker(7, n)}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	g := &ShardGroup{Store: st, Engine: &receiptRouteEngine{role: raftengine.StateFollower, conf: n}}
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 1, []distribution.RouteDescriptor{{RouteID: 3, GroupID: 7}})
	shards := NewShardStore(routes, map[uint64]*ShardGroup{7: g})
	key := []byte(DynamoItemPrefix + "t|1|a\x00\x01")
	g.leaderRead = func(context.Context) (leaseReadResult, error) {
		st.marker = dynamoActivationMarker(7, n)
		return leaseReadResult{appliedIndex: 20}, nil
	}
	active, err := shards.DynamoItemReceiptsActive(ctx, key)
	require.NoError(t, err)
	require.True(t, active)
}
