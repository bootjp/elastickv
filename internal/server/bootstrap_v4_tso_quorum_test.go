package server

import (
	"context"
	"encoding/binary"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/internal/tsowiring"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func prepareV4DedicatedTSOQuorum(t *testing.T, base string, identities []*multiEnablementIdentity) {
	t.Helper()
	const group = noderuntime.DedicatedTSORaftGroupID
	for i := range identities[0].raw.Members {
		identities[0].raw.Members[i].Groups = []uint64{group}
	}
	var servers []raftengine.Server
	for _, member := range identities {
		member.dir = noderuntime.GroupDataDir(base, member.id, group, false)
		multiEnablementWriteGroupConfig(t, member, group)
		servers = append(servers, raftengine.Server{ID: member.id, Address: member.address, Suffrage: noderuntime.VoterSuffrage})
	}
	var legacy []*multiEnablementProcess
	t.Cleanup(func() { multiEnablementStop(t, legacy) })
	for _, member := range identities {
		legacy = append(legacy, multiEnablementStartGroupMember(t, base, member, servers, false, group))
	}
	leader := multiEnablementLeader(t, legacy)
	// A legacy TSO reservation ensures the agreed baseline includes a real
	// dedicated FSM snapshot, without committing cutover ahead of the test.
	entry := binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), 42)
	result, err := leader.runtime.Engine.Propose(t.Context(), entry)
	require.NoError(t, err)
	require.Nil(t, result.Response)
	for _, member := range legacy {
		require.Eventually(t, func() bool {
			return member.runtime.Engine.Status().LastSnapshotIndex >= result.CommitIndex
		}, enablementE2EWait, 20*time.Millisecond)
	}
	multiEnablementStop(t, legacy)
	manifest := multiEnablementGroupBaseline(t, identities, group)
	acks := make([][]byte, 0, len(identities))
	for _, member := range identities {
		acks = append(acks, multiEnablementPrepareAck(t, member, manifest))
	}
	payload, err := clusterbootstrap.AssembleBootstrapActivation(manifest, manifest.BaselineContext, acks)
	require.NoError(t, err)
	activation := filepath.Join(base, "tso-activation.bin")
	require.NoError(t, os.WriteFile(activation, payload, 0o600))
	for _, member := range identities {
		member.raw.ActivationFile = activation
		multiEnablementWriteGroupConfig(t, member, group)
	}
}

type v4DedicatedTSOPeer struct {
	base     string
	modeFile string
	identity *multiEnablementIdentity
	runtime  *clusterbootstrap.GroupRuntime
	state    *kv.TSOStateMachine
	network  *clusterbootstrap.BootstrapNetwork
	wiring   tsowiring.Wiring
}

func newV4DedicatedTSOPeers(base, modeFile string, identities []*multiEnablementIdentity) []v4DedicatedTSOPeer {
	peers := make([]v4DedicatedTSOPeer, len(identities))
	for i, identity := range identities {
		peers[i] = v4DedicatedTSOPeer{base: base, identity: identity, modeFile: modeFile}
	}
	return peers
}

func startV4DedicatedTSOPeer(t *testing.T, p *multiEnablementProcess, tso *v4DedicatedTSOPeer, local *kv.ShardGroup, shards map[uint64]*kv.ShardGroup) {
	t.Helper()
	runtime := tso.runtime
	gate := &clusterbootstrap.StartupPublicKVGate{Domain: p.domain, BlockRuntime: func() bool { return !runtime.PublicReady() }}
	gate.MarkReady()
	auth := nodeauth.AdminGRPCInterceptors{Unary: []grpc.UnaryServerInterceptor{gate.UnaryInterceptor},
		Stream: []grpc.StreamServerInterceptor{gate.StreamInterceptor}}
	server := grpc.NewServer(raftRuntimeServerOptions(runtime.TransportServerOptions, auth)...)
	clusterbootstrap.RuntimeCore(runtime).RegisterGRPC(server)
	opts := append(dedicatedTimestampCutoverOptions(shards), internalTimestampOptions(p.coordinate)...)
	opts = append(opts, clusterbootstrap.BootstrapInternalPolicyOptions(runtime, local.Proposer())...)
	pb.RegisterInternalServer(server, adapter.NewInternalWithEngine(nil, runtime.Engine, p.coordinate.Clock(), nil, opts...))
	pb.RegisterDistributionServer(server, adapter.NewDistributionServer(nil, nil,
		adapter.WithDistributionTimestampAllocator(tso.wiring.ServerAllocator),
		adapter.WithDistributionTSOActivationGate(tso.wiring.AuthorizeActivation)))
	serveV4AdditionalPeer(t, p, runtime, server)
	clusterbootstrap.StartBootstrapActivationWorkers(p.ctx, p.eg, []*clusterbootstrap.GroupRuntime{runtime}, shards)
}

func serveV4AdditionalPeer(t *testing.T, p *multiEnablementProcess, runtime *clusterbootstrap.GroupRuntime, server *grpc.Server) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(p.ctx, "tcp", runtime.Spec.Address)
	require.NoError(t, err)
	p.eg.Go(func() error {
		stop := context.AfterFunc(p.ctx, server.Stop)
		defer stop()
		err := server.Serve(listener)
		if errors.Is(err, grpc.ErrServerStopped) {
			return nil
		}
		return errors.WithStack(err)
	})
}

func activateV4DedicatedPhaseD(t *testing.T, ctx context.Context, peers []v4DedicatedTSOPeer) uint64 {
	t.Helper()
	// The first process hosts the target data runtime as well as a catalog
	// replica, so its group-zero leader can inspect both participants.
	owner := peers[0]
	require.Eventually(t, func() bool {
		for _, peer := range peers {
			if !peer.runtime.PublicReady() {
				return false
			}
		}
		return true
	}, enablementE2EWait, 20*time.Millisecond)
	var leader v4DedicatedTSOPeer
	require.Eventually(t, func() bool {
		for _, peer := range peers {
			if peer.runtime.Engine.State() == raftengine.StateLeader {
				leader = peer
				return true
			}
		}
		return false
	}, enablementE2EWait, 20*time.Millisecond)
	transferV4Leadership(t, ctx, leader.runtime, owner.runtime, owner.identity)
	require.NoError(t, owner.wiring.RuntimeController.ApplyMode(kv.TSOModeShadow))
	require.NoError(t, owner.wiring.RuntimeController.ApplyMode(kv.TSOModeCutover))
	reserveV4DedicatedTimestamp(t, ctx, peers[1], owner, false)
	require.NoError(t, owner.wiring.RuntimeController.ApplyMode(kv.TSOModePhaseD))
	floor := reserveV4DedicatedTimestamp(t, ctx, peers[1], owner, true)
	require.Positive(t, floor)
	require.Equal(t, floor, owner.state.PhaseDFloor())
	return floor
}

func reserveV4DedicatedTimestamp(t *testing.T, ctx context.Context, caller, leader v4DedicatedTSOPeer, phaseD bool) uint64 {
	t.Helper()
	// Phase D prepares the data groups, then commits and releases the floor.
	// Bound the whole exchange, including retries, with one RPC context.
	budget := enablementE2EWait
	if phaseD {
		budget += enablementE2EWait
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	for {
		require.NoError(t, ctx.Err())
		response := &pb.GetTimestampResponse{}
		handled, err := caller.network.Startup(ctx, noderuntime.DedicatedTSORaftGroupID, leader.identity.address,
			pb.Distribution_GetTimestamp_FullMethodName, &pb.GetTimestampRequest{Count: 1, ActivateCutover: true, ActivatePhaseD: phaseD}, response)
		require.True(t, handled)
		if err == nil {
			// A second reservation must never hide an invalid successful reply.
			require.NoError(t, ctx.Err())
			require.Greater(t, response.GetTimestamp(), response.GetPhaseDFloor())
			require.Equal(t, uint32(1), response.GetCount())
			require.True(t, response.GetCommittedByDedicatedTso())
			require.True(t, response.GetCutoverActive())
			require.Equal(t, phaseD, response.GetPhaseDActive())
			return response.GetPhaseDFloor()
		}
		// A leadership transfer can cancel the peer's admission context
		// independently of the caller. Never retry a canceled caller.
		if ctx.Err() != nil || !retryableV4ReservationError(err) {
			t.Fatalf("dedicated timestamp reservation (phase D=%t): %v", phaseD, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("dedicated timestamp reservation (phase D=%t): %v, last error: %v", phaseD, ctx.Err(), err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func retryableV4ReservationError(err error) bool {
	if errors.IsAny(err, raftadmission.ErrClosed, raftadmission.ErrStale, context.Canceled, kv.ErrTSOPhaseDActivationPending) {
		return true
	}
	// The fixture pins the TSO leader. A failed precondition may also mean
	// a missing activation gate, so report it immediately.
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.Aborted || code == codes.Canceled || code == codes.ResourceExhausted
}

func TestV4ReservationRetryPolicy(t *testing.T) {
	for _, tc := range []struct {
		code  codes.Code
		retry bool
	}{
		{codes.Unavailable, true},
		{codes.Aborted, true},
		{codes.Canceled, true},
		{codes.ResourceExhausted, true},
		{codes.FailedPrecondition, false}, // An activation gate can be missing.
		{codes.DeadlineExceeded, false},
		{codes.Internal, false}, // The allocator can return an invalid window.
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			err := errors.WithStack(status.Error(tc.code, "timestamp reservation"))
			require.Equal(t, tc.retry, retryableV4ReservationError(err))
		})
	}
}

func assertV4PrepareDrainPending(t *testing.T, ctx context.Context, p *multiEnablementProcess) {
	t.Helper()
	var err error
	require.Eventually(t, func() bool {
		_, err = v4StableSnapshot(ctx, p, "before prepare drain worker")
		// Readiness can briefly close during the elections after a restart.
		// Stop on a successful snapshot or an error unrelated to convergence.
		return ctx.Err() != nil || !errors.IsAny(err, kv.ErrTSOCommitFloorUnavailable,
			raftadmission.ErrClosed, raftadmission.ErrStale, context.Canceled)
	}, enablementE2EWait, 50*time.Millisecond, "snapshot attempt must get past authority convergence")
	require.ErrorIs(t, err, kv.ErrSnapshotPrepareDrainPending)
}

// The Redis ingress owns data admission throughout snapshot issuance, including
// local VerifyLeader and watermark proposals. Exercise the same ownership here.
func v4StableSnapshot(ctx context.Context, p *multiEnablementProcess, label string) (kv.ReadSnapshot, error) {
	owned, finish, err := p.domain.OperationAdmission(ctx, p.runtime.Spec.ID, kv.AdmissionData)
	if err != nil {
		return kv.ReadSnapshot{}, errors.WithStack(err)
	}
	request := kv.NewReadRequest(owned, p.coordinate, p.shards, nil)
	defer request.Close()
	snapshot, err := request.LatestStableTargets(request.Context(), label, []kv.ReadFenceTarget{{GroupID: 1}, {GroupID: 2}})
	return snapshot, finish(err)
}

func runV4PrepareDrain(p *multiEnablementProcess) {
	p.eg.Go(func() error {
		p.shards.RunProtectedSnapshotPrepareDrain(p.ctx)
		return nil
	})
}

func waitForV4PrepareDrain(t *testing.T, ctx context.Context, p *multiEnablementProcess, floor uint64) {
	t.Helper()
	require.Positive(t, floor)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		snapshot, err := v4StableSnapshot(ctx, p, "after prepare drain worker")
		require.NoError(collect, err)
		require.GreaterOrEqual(collect, snapshot.Timestamp(), floor)
	}, enablementE2EWait, 50*time.Millisecond)
}

func revalidateReopenedV4PrepareDrain(t *testing.T, ctx context.Context, node *multiEnablementProcess,
	target *clusterbootstrap.GroupRuntime, tso *v4DedicatedTSOPeer, floor uint64,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		return node.runtime.PublicReady() && target.PublicReady() && tso.runtime.PublicReady()
	}, enablementE2EWait, 20*time.Millisecond)
	require.Equal(t, floor, tso.state.PhaseDFloor())
	assertV4PrepareDrainPending(t, ctx, node)
	runV4PrepareDrain(node)
	waitForV4PrepareDrain(t, ctx, node, floor)
}

func transferV4Leadership(t *testing.T, ctx context.Context, leader, target *clusterbootstrap.GroupRuntime, identity *multiEnablementIdentity) {
	t.Helper()
	if leader == target {
		return
	}
	manager := testutil.RequireType[raftengine.Admin](t, leader.Engine)
	owned, finish, err := leader.BootstrapDomain.OperationAdmission(ctx, leader.Spec.ID, kv.AdmissionControl)
	require.NoError(t, err)
	err = finish(manager.TransferLeadershipToServer(owned, identity.id, identity.address))
	// Leadership can change before the old leader validates the result.
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, raftengine.ErrLeadershipLost) {
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		return target.Engine.State() == raftengine.StateLeader && target.PublicReady()
	}, enablementE2EWait, 20*time.Millisecond)
}
