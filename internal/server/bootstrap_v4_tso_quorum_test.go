package server

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/internal/tsowiring"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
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
	base              string
	modeFile          string
	identity          *multiEnablementIdentity
	runtime           *clusterbootstrap.GroupRuntime
	state             *kv.TSOStateMachine
	network           *clusterbootstrap.BootstrapNetwork
	wiring            tsowiring.Wiring
	sessionGeneration func() uint64
	shards            map[uint64]*kv.ShardGroup
	cutoverFloor      uint64
}

func newV4DedicatedTSOPeers(base, modeFile string, identities []*multiEnablementIdentity) []v4DedicatedTSOPeer {
	peers := make([]v4DedicatedTSOPeer, len(identities))
	for i, identity := range identities {
		peers[i] = v4DedicatedTSOPeer{base: base, identity: identity, modeFile: modeFile}
	}
	return peers
}

func v4TSOGenerationReader(t *testing.T, domain *clusterbootstrap.BootstrapDomain) func() uint64 {
	t.Helper()
	owner := domain.Owners[noderuntime.DedicatedTSORaftGroupID]
	require.NotNil(t, owner)
	return func() uint64 {
		group, _ := owner.GroupProjection(noderuntime.DedicatedTSORaftGroupID)
		return group.Generation
	}
}

func startV4DedicatedTSOPeer(t *testing.T, p *multiEnablementProcess, tso *v4DedicatedTSOPeer, local *kv.ShardGroup, shards map[uint64]*kv.ShardGroup) {
	t.Helper()
	runtime := tso.runtime
	tso.shards = shards
	tso.sessionGeneration = v4TSOGenerationReader(t, runtime.BootstrapDomain)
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

// Snapshot existing data commits before the first cutover attempt. The
// allocator's authoritative term floor may exceed the legacy TSO allocation.
// These local observations are only a lower bound for checking the reply.
// The allocator still has to fence every data group at its leader.
func v4InitialCutoverOwner(t testing.TB, peers []v4DedicatedTSOPeer) v4DedicatedTSOPeer {
	t.Helper()
	owner := peers[0]
	for i, peer := range peers {
		// This split starts both the catalog (1) and target (2) on every
		// peer. Missing wiring must fail even without a transport failure.
		for _, id := range []uint64{1, 2} {
			group := peer.shards[id]
			require.NotNil(t, group, "TSO peer %d missing data group %d", i, id)
			require.NotNil(t, group.Store, "TSO peer %d missing store for group %d", i, id)
			owner.cutoverFloor = max(owner.cutoverFloor, group.Store.LastCommitTS())
		}
	}
	return owner
}

// Only the first reservation needs the seeded data floor. Keep sampling and
// dispatch together so the split and its controlled RPCs exercise the same path.
func reserveV4InitialCutover(t testing.TB, ctx context.Context, peers []v4DedicatedTSOPeer) {
	t.Helper()
	initial := v4InitialCutoverOwner(t, peers)
	reserveV4DedicatedTimestamp(t, ctx, peers[1], initial, false)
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
	reserveV4InitialCutover(t, ctx, peers)
	// Phase D probes every member. A cutover reply only guarantees that
	// the owner applied the marker, not that the followers can attest to it.
	require.Eventually(t, func() bool {
		for _, peer := range peers {
			if !peer.state.CutoverActive() {
				return false
			}
		}
		return true
	}, enablementE2EWait, 20*time.Millisecond, "all TSO peers must apply cutover before Phase D")
	require.NoError(t, owner.wiring.RuntimeController.ApplyMode(kv.TSOModePhaseD))
	floor := reserveV4DedicatedTimestamp(t, ctx, peers[1], owner, true)
	require.Positive(t, floor)
	require.Equal(t, floor, owner.state.PhaseDFloor())
	return floor
}

func reserveV4DedicatedTimestamp(t testing.TB, ctx context.Context, caller, leader v4DedicatedTSOPeer, phaseD bool) uint64 {
	t.Helper()
	// Even a direct initial dispatch must carry a sampled data floor.
	if !phaseD && !leader.state.CutoverActive() {
		require.Greater(t, leader.cutoverFloor, leader.state.AllocationFloor(), "missing seeded data above legacy allocation")
	}
	started := time.Now()
	floor, err := requestV4DedicatedTimestamp(ctx, caller, leader, phaseD)
	if err != nil {
		require.NoError(t, err, "TSO reservation %s -> %s phaseD=%t elapsed=%s leaderState=%v",
			caller.identity.id, leader.identity.id, phaseD, time.Since(started), leader.runtime.Engine.State())
	}
	return floor
}

const v4ReservationRetryInterval = 100 * time.Millisecond

func v4ReservationBudget(phaseD bool) time.Duration {
	if phaseD {
		// Keep the three fanout windows from the protected split fixture.
		// The shared deadline includes backoff and never moves on retry.
		return 3*(enablementE2EWait+v4ReservationRetryInterval) + time.Second
	}
	return enablementE2EWait
}

func requestV4DedicatedTimestamp(parent context.Context, caller, leader v4DedicatedTSOPeer, phaseD bool) (uint64, error) {
	// A single deadline covers RPCs, backoff and the session owner lock
	// acquired when rechecking a denial. Check it before releasing it.
	ctx, cancel := context.WithTimeout(parent, v4ReservationBudget(phaseD))
	defer cancel()
	var retries v4ReservationRetries
	floor, err := retries.reserve(ctx, caller, leader, phaseD)
	ended := v4ReservationContextError(ctx)
	if err == nil && ended == nil {
		return floor, nil
	}
	return 0, retries.failure(err, ended)
}

func (retries *v4ReservationRetries) reserve(ctx context.Context, caller, leader v4DedicatedTSOPeer, phaseD bool) (uint64, error) {
	deadline, _ := ctx.Deadline()
	for {
		if err := v4ReservationContextError(ctx); err != nil {
			return 0, err
		}
		// The RPC itself can advance the leader's applied floor. Sample
		// it first so a replay cannot validate against its own fields.
		generation := caller.sessionGeneration()
		applied, wasActive := retries.sample(leader.state)
		if err := retries.dispatchError(ctx, applied); err != nil {
			return 0, err
		}
		attempt, stop := context.WithTimeout(ctx, enablementE2EWait)
		response, err, terminal := callV4DedicatedTimestamp(ctx, attempt, caller, leader, phaseD)
		stop()
		if terminal != nil {
			return 0, terminal
		}
		if err == nil {
			return retries.validateV4TimestampReservation(response, phaseD, wasActive, applied, leader)
		}
		// The final term check can fail after commit with the same status
		// as a preflight check. This fixture expects one reservation at a
		// time. If the window advanced during the failed RPC, fail closed.
		if end := leader.state.AllocationFloor(); end > applied {
			return 0, errors.Wrapf(err, "allocation advanced during failed reservation (before=%d, end=%d)", applied, end)
		}
		if !caller.retryV4Reservation(err, phaseD, generation) {
			return 0, errors.WithStack(err)
		}
		retries.record(err, applied)
		select {
		case <-ctx.Done():
		case <-time.After(min(v4ReservationRetryInterval, time.Until(deadline))):
		}
	}
}

// A failed RPC may qualify for a retry. A late success must never be
// replayed, even when the overall reservation still has time left.
func callV4DedicatedTimestamp(ctx, attempt context.Context, caller, leader v4DedicatedTSOPeer, phaseD bool) (response *pb.GetTimestampResponse, rpcErr, terminal error) {
	if ended := v4ReservationContextError(attempt); ended != nil {
		return nil, nil, ended
	}
	response = &pb.GetTimestampResponse{}
	handled, err := caller.network.Startup(attempt, noderuntime.DedicatedTSORaftGroupID, leader.identity.address,
		pb.Distribution_GetTimestamp_FullMethodName, &pb.GetTimestampRequest{Count: 1, ActivateCutover: true, ActivatePhaseD: phaseD}, response)
	if ended := v4ReservationContextError(ctx); ended != nil {
		return nil, nil, errors.Wrap(errors.Join(ended, err), "reservation ended during RPC")
	}
	if !handled {
		return nil, nil, errors.Errorf("dedicated timestamp RPC was not handled (error %v)", err)
	}
	if err == nil {
		if ended := v4ReservationContextError(attempt); ended != nil {
			return nil, nil, errors.Wrap(ended, "late timestamp reservation reply")
		}
	}
	return response, err, nil
}

// A rejected retry says nothing about a prior disconnect. Keep the first
// unresolved call and its allocation floor until the reservation ends.
type v4ReservationRetries struct {
	last        error
	refused     error
	interrupted error
	before      uint64
	cutoverEnd  uint64
}

// Keep the last allocation observed before Phase D. The marker may already
// be active on retry if an earlier call stopped between release and issuance.
func (r *v4ReservationRetries) sample(state *kv.TSOStateMachine) (uint64, bool) {
	end := state.AllocationFloor()
	active := state.PhaseDActive()
	if !active {
		r.cutoverEnd = end
	}
	return end, active
}

func (r *v4ReservationRetries) record(err error, applied uint64) {
	if !v4ReservationInterrupted(err) {
		r.refused = err
	} else if r.interrupted == nil {
		r.interrupted, r.before = err, applied
	}
	r.last = err
}

// Keep bounded evidence regardless of where cancellation was observed:
// before dispatch, during an RPC, rechecking the session or in backoff.
// Another transport failure cannot supersede the last definite refusal.
func (r v4ReservationRetries) failure(err, ended error) error {
	causes := []error{r.interrupted}
	if ended != nil {
		causes = append(causes, ended, r.refused, r.last)
	}
	for _, cause := range causes {
		if cause != nil && !errors.Is(err, cause) {
			err = errors.Join(err, cause)
		}
	}
	return err
}

func (r v4ReservationRetries) dispatchError(ctx context.Context, current uint64) error {
	// Reading the session generation takes the owner lock. The caller's
	// deadline can expire there even before cancellation is delivered.
	if err := v4ReservationContextError(ctx); err != nil {
		return err
	}
	if r.interrupted == nil || current <= r.before {
		return nil
	}
	return errors.Wrapf(r.last, "allocation advanced after disconnect (before=%d, end=%d)", r.before, current)
}

func v4ReservationInterrupted(err error) bool {
	if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
		return true
	}
	s := v4ReservationRemoteStatus(err)
	if s == nil || strings.HasPrefix(v4ReservationStatusMessage(s), "reserve dedicated TSO window: ") {
		return false
	}
	return s.Code() == codes.Canceled || s.Code() == codes.DeadlineExceeded || s.Code() == codes.Unavailable
}

// The local handshake rejects an obsolete hello before invoking GetTimestamp.
// A wire PermissionDenied or a stable local denial is not a reconnect signal.
func (p v4DedicatedTSOPeer) retryV4Reservation(err error, phaseD bool, generation uint64) bool {
	if errors.Is(err, peersession.ErrDenied) {
		return generation != 0 && !errors.Is(err, kv.ErrTransactionOutcomeUnknown) && p.sessionGeneration() > generation
	}
	return retryableV4ReservationError(err, phaseD)
}

// A timer can reach its deadline before its cancellation is delivered.
func v4ReservationContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (retries v4ReservationRetries) validateV4TimestampReservation(r *pb.GetTimestampResponse, phaseD, wasActive bool, before uint64, leader v4DedicatedTSOPeer) (uint64, error) {
	state := leader.state
	floor := r.GetPhaseDFloor()
	previous := r.GetPreviousAllocationFloor()
	end := state.AllocationFloor()
	minimum := max(before, floor, leader.cutoverFloor)
	// A lost RPC may apply only its marker after our sample, leaving the
	// retry to issue from an already active HLC. Check for a lost window below.
	activating := phaseD && !wasActive && retries.interrupted == nil
	if previous < minimum || r.GetTimestamp() <= previous || r.GetTimestamp() > end ||
		!validV4ReservationHeader(r, activating, retries.cutoverEnd) || !matchesV4ReservationMode(r, phaseD, state) {
		return 0, errors.Errorf("invalid timestamp reservation (phase D=%t, before=%d, minimum=%d, end=%d): %v", phaseD, before, minimum, end, r)
	}
	// A disconnected request can apply after the retry has started but
	// before it reserves its own window. The previous floor exposes this
	// ambiguity. Pre-existing data commits and the first Phase D marker
	// can both legitimately exceed the legacy TSO allocation.
	if retries.interrupted != nil && previous > minimum {
		return 0, errors.Wrapf(retries.interrupted, "intervening allocation on retry (before=%d, minimum=%d, previous=%d)", retries.before, minimum, previous)
	}
	return floor, nil
}

// Activation uses the ordinary window protocol. A band cannot activate either marker.
func validV4ReservationHeader(r *pb.GetTimestampResponse, activating bool, cutoverEnd uint64) bool {
	// A fresh barrier must allow legacy abortTSFrom(cutoverEnd, 0).
	if r.GetPhaseDActive() && r.GetPhaseDFloor() <= cutoverEnd {
		return false
	}
	// resumePendingPhaseD issues exactly marker+1. After activation the HLC
	// may jump, including on retry if only the marker survived a failed RPC.
	if activating && (r.GetPreviousAllocationFloor() != r.GetPhaseDFloor() || r.GetTimestamp() != r.GetPhaseDFloor()+1) {
		return false
	}
	return r.GetCount() == 1 && r.GetCommittedByDedicatedTso() &&
		r.GetReservationProtocolVersion() == 0 && r.GetCommittedBandEnd() == 0 && r.GetPreviousIssuedCursor() == 0
}

func matchesV4ReservationMode(r *pb.GetTimestampResponse, phaseD bool, state *kv.TSOStateMachine) bool {
	return r.GetCutoverActive() && state.CutoverActive() &&
		r.GetPhaseDActive() == phaseD && state.PhaseDActive() == phaseD &&
		(r.GetPhaseDFloor() != 0) == phaseD && r.GetPhaseDFloor() == state.PhaseDFloor()
}

func retryableV4ReservationError(err error, phaseD bool) bool {
	// Revalidation after a successful call may report both outcome
	// unknown and stale admission. Never replay the lost reservation.
	if errors.Is(err, kv.ErrTransactionOutcomeUnknown) {
		return false
	}
	if errors.IsAny(err, raftadmission.ErrClosed, raftadmission.ErrStale, context.Canceled,
		kv.ErrTSOPhaseDActivationPending, kv.ErrTSONotLeader, kv.ErrLeaderNotFound) {
		return true
	}
	// A remote prepare inspection has its own shorter deadline in Phase D.
	// Only the caller can decide whether the shared budget is still live.
	if errors.Is(err, context.DeadlineExceeded) {
		return phaseD
	}
	return retryableV4RemoteRefusal(err, phaseD)
}

// The startup transport does not carry Go error identities. Inspect the
// original gRPC status, including the nested status text emitted by a
// wrapped handler. A missing activation gate uses the same status code
// as a temporarily missing leader and must remain terminal.
func retryableV4RemoteRefusal(err error, phaseD bool) bool {
	s := v4ReservationRemoteStatus(err)
	return s != nil && retryableV4Status(s, phaseD)
}

func v4ReservationRemoteStatus(err error) *status.Status {
	var remote interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &remote) {
		return nil
	}
	return remote.GRPCStatus()
}

func v4ReservationStatusMessage(s *status.Status) string {
	return strings.TrimPrefix(s.Message(), "rpc error: code = "+s.Code().String()+" desc = ")
}

func retryableV4Status(s *status.Status, phaseD bool) bool {
	message := v4ReservationStatusMessage(s)
	if cause, proposal := v4ReservationProposalError(message); proposal {
		return retryableV4ProposalRefusal(s.Code(), cause, phaseD)
	}
	switch s.Code() {
	case codes.DeadlineExceeded:
		return phaseD
	case codes.Canceled, codes.Aborted, codes.ResourceExhausted:
		return true
	case codes.Unavailable:
		return retryableV4Unavailable(message, phaseD)
	case codes.Unknown:
		return message == raftadmission.ErrClosed.Error() || message == raftadmission.ErrStale.Error()
	case codes.FailedPrecondition:
		return retryableV4LeaderRefusal(message)
	case codes.OK, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied,
		codes.OutOfRange, codes.Unimplemented, codes.Internal, codes.DataLoss, codes.Unauthenticated:
		return false
	}
	return false
}

func retryableV4LeaderRefusal(message string) bool {
	// Preparation and revalidation annotate the same sentinel differently.
	// A joined term error puts the underlying transport failure on a new line.
	primary, _, _ := strings.Cut(message, "\n")
	for _, cause := range []error{kv.ErrLeaderNotFound, kv.ErrTSONotLeader} {
		if primary == cause.Error() || strings.HasSuffix(primary, ": "+cause.Error()) {
			return true
		}
	}
	return false
}

// The allocator can join a leader refusal to a lost proposal receipt.
// The pending marker wraps the join. The other markers are inside it.
func v4ReservationProposalError(message string) (string, bool) {
	detail, allocator := strings.CutPrefix(message, "reserve dedicated TSO window: ")
	if !allocator {
		return "", false
	}
	for _, stage := range []string{"tso commit allocation floor", "tso commit cutover marker", "commit pending phase D", "tso commit phase-D marker"} {
		if _, cause, ok := strings.Cut(detail, stage+": "); ok {
			return strings.TrimPrefix(cause, kv.ErrTSONotLeader.Error()+"\n"), true
		}
	}
	return "", false
}

// Once submitted, cancellation or leadership loss can leave an applied
// window behind. Only retry a refusal known to precede the append.
func retryableV4ProposalRefusal(code codes.Code, cause string, phaseD bool) bool {
	// Group zero routes proposals through the shard's dynamic wrapper.
	cause = strings.TrimPrefix(cause, "kv: dynamic wrapped propose: ")
	cause, denied := strings.CutPrefix(cause, raftengine.ErrNativeAdmissionDenied.Error()+": ")
	// mutateNative adds this mark only when its action never ran.
	if code == codes.Canceled {
		return denied && cause == context.Canceled.Error()
	}
	if code == codes.DeadlineExceeded {
		return denied && phaseD && cause == context.DeadlineExceeded.Error()
	}
	if code != codes.FailedPrecondition && code != codes.Unavailable {
		return false
	}
	switch cause {
	case "etcd raft engine is not leader", "etcd raft leadership transfer is in progress",
		raftengine.ErrNotLeader.Error(), raftengine.ErrLeadershipTransferInProgress.Error(), raftengine.ErrStaleAdmissionTerm.Error(),
		raftadmission.ErrStale.Error(), raftadmission.ErrClosed.Error():
		return true
	}
	return false
}

// timestampRPCError also maps untyped allocator failures to Unavailable.
// A failed validation or a missing receipt must survive the first attempt.
// Only retry a wrapped allocator error for a known transient cause.
func retryableV4Unavailable(message string, phaseD bool) bool {
	cause, allocator := strings.CutPrefix(message, "reserve dedicated TSO window: ")
	if !allocator {
		return true // The transport itself can be unavailable.
	}
	// A malformed watermark joins the protocol error to the unavailable
	// floor. Check both causes before considering a temporary election.
	if strings.Contains(cause, "\n"+kv.ErrTSOProtocolUnsupported.Error()) {
		return false
	}
	if detail, unsupported := strings.CutSuffix(cause, ": "+kv.ErrTSOProtocolUnsupported.Error()); unsupported {
		return phaseD && retryableV4ProtocolCheck(detail)
	}
	primary, _, _ := strings.Cut(cause, "\n")
	// Both elections and permanent shard setup errors carry the same
	// sentinel. Use the detail from the local fence or the remote probe.
	if detail, floor := strings.CutSuffix(primary, ": "+kv.ErrTSOCommitFloorUnavailable.Error()); floor {
		return retryableV4FloorCheck(detail, phaseD)
	}
	return primary == kv.ErrTSOCommitFloorUnavailable.Error() || transientV4AllocatorCause(primary)
}

func retryableV4FloorCheck(detail string, phaseD bool) bool {
	if _, peer, read := strings.Cut(detail, " watermark: "); read {
		return retryableV4PeerProbe(peer, phaseD)
	}
	if _, reason, fenced := strings.Cut(detail, " leader: "); fenced {
		// Local ReadIndex failures are formatted into the floor error.
		// A missed deadline is distinct from an unavailable leader.
		reason = strings.TrimPrefix(reason, raftengine.ErrNativeAdmissionDenied.Error()+": ")
		return retryableV4PeerProbe(reason, phaseD) || transientV4AllocatorCause(reason)
	}
	return detail == "tso initialize leader term commit floor" ||
		strings.HasSuffix(detail, " has no known leader") ||
		strings.HasSuffix(detail, " is not led by this node")
}

func transientV4AllocatorCause(primary string) bool {
	if strings.Contains(primary, ": rpc error: code = Unavailable desc = ") {
		return true
	}
	if _, remote, ok := strings.Cut(primary, "rpc error: code = Unknown desc = "); ok {
		primary = remote
	}
	// gRPC loses the native engine marks and the snapshot generation
	// check's activation-pending identity. Only match complete causes.
	if primary == adapter.ErrNotLeader.Error() {
		return true
	}
	for _, cause := range []string{
		"etcd raft engine is not leader", "etcd raft leadership transfer is in progress",
		kv.ErrCeilingExpired.Error(), kv.ErrTSOPhaseDActivationPending.Error(),
		raftadmission.ErrClosed.Error(), raftadmission.ErrStale.Error(), raftengine.ErrLeadershipLost.Error(),
		raftengine.ErrNotLeader.Error(), raftengine.ErrLeadershipTransferInProgress.Error(), raftengine.ErrStaleAdmissionTerm.Error(),
	} {
		if primary == cause || strings.HasSuffix(primary, ": "+cause) {
			return true
		}
	}
	return false
}

// Membership and capability checks annotate ErrTSOProtocolUnsupported.
// A genuine negative capability reply has no embedded refusal.
func retryableV4ProtocolCheck(detail string) bool {
	_, reason, ok := strings.Cut(detail, " lacks prepare evidence protocol: ")
	if !ok {
		_, reason, ok = strings.Cut(detail, " membership unavailable: ")
	}
	return ok && retryableV4PeerProbe(reason, true) // Only Phase D checks the protocol.
}

func v4ProbeDeadline(reason string) bool {
	reason = strings.TrimPrefix(reason, "rpc error: code = Unknown desc = ")
	// ReadIndex may time out while acquiring the peer admission lock.
	reason = strings.TrimPrefix(reason, raftengine.ErrNativeAdmissionDenied.Error()+": ")
	return reason == context.DeadlineExceeded.Error() || strings.HasPrefix(reason, "rpc error: code = DeadlineExceeded desc = ")
}

func retryableV4PeerProbe(reason string, phaseD bool) bool {
	// A remote watermark timeout can be embedded in an Unavailable status.
	if v4ProbeDeadline(reason) {
		return phaseD
	}
	reason = strings.TrimPrefix(reason, "rpc error: code = Unknown desc = ")
	for _, code := range []codes.Code{codes.Canceled, codes.Unavailable, codes.ResourceExhausted, codes.Aborted} {
		if strings.HasPrefix(reason, "rpc error: code = "+code.String()+" desc = ") {
			return true
		}
	}
	switch reason {
	case context.Canceled.Error(), raftadmission.ErrClosed.Error(), raftadmission.ErrStale.Error():
		return true
	}
	return false
}

// Intercept the same fatal assertion used by the real split caller.
// In cutover mode the returned floor is zero even on success.
type v4ReservationFailure struct {
	testing.TB
	message string
}

func (f *v4ReservationFailure) Errorf(format string, args ...any) {
	f.message = fmt.Sprintf(format, args...)
}

func (f *v4ReservationFailure) FailNow() { panic(f) }

func TestV4ReservationFailsSplitOnInvalidSuccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		late bool
		want string
	}{
		{"malformed", false, "invalid timestamp reservation"},
		{"late", true, context.DeadlineExceeded.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					state := newV4ReservationState(t, phaseD)
					calls := 0
					caller, leader := newV4ReservationPeers(t, phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
						calls++
						applyV4ReservationEnd(t, state, 10)
						if tc.late {
							<-ctx.Done()
							require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
						} else {
							r.Count = 0
						}
						return true, nil
					})
					failure := &v4ReservationFailure{TB: t}
					require.PanicsWithValue(t, failure, func() {
						reserveV4DedicatedTimestamp(failure, t.Context(), caller, leader, phaseD)
					})
					require.Contains(t, failure.message, tc.want)
					var elapsed time.Duration
					if tc.late {
						elapsed = 15 * time.Second
					}
					require.Contains(t, failure.message, fmt.Sprintf("caller -> owner phaseD=%t elapsed=%s leaderState=%v", phaseD, elapsed, raftengine.StateLeader))
					require.Equal(t, 1, calls)
				})
			}
		})
	}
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
		{codes.FailedPrecondition, false},
		{codes.Internal, false},
		{codes.InvalidArgument, false},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			err := errors.WithStack(status.Error(tc.code, "timestamp reservation"))
			require.Equal(t, tc.retry, retryableV4ReservationError(err, false))
			require.Equal(t, tc.retry, retryableV4ReservationError(err, true))
		})
	}
	for _, err := range []error{raftadmission.ErrClosed, raftadmission.ErrStale, context.Canceled, kv.ErrTSONotLeader, kv.ErrLeaderNotFound, kv.ErrTSOPhaseDActivationPending} {
		for _, phaseD := range []bool{false, true} {
			require.True(t, retryableV4ReservationError(errors.WithStack(err), phaseD), "%v", err)
		}
	}
	for _, err := range []error{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "inspect prepare evidence")} {
		require.False(t, retryableV4ReservationError(errors.WithStack(err), false))
		require.True(t, retryableV4ReservationError(errors.WithStack(err), true))
	}
}

const v4CapabilityPrefix = "reserve dedicated TSO window: check phase-D protocol: group 1 member 127.0.0.1:99 lacks prepare evidence protocol"

func v4CapabilityRefusal(detail string) error {
	message := v4CapabilityPrefix
	if detail != "" {
		message += ": " + detail
	}
	return status.Error(codes.Unavailable, message+": "+kv.ErrTSOProtocolUnsupported.Error())
}

func TestV4ReservationCapabilityProbe(t *testing.T) {
	for _, tc := range []struct {
		name   string
		detail string
		retry  bool
	}{
		{"deadline", "rpc error: code = DeadlineExceeded desc = context deadline exceeded", true},
		{"local timeout", context.DeadlineExceeded.Error(), true},
		{"peer canceled", "rpc error: code = Canceled desc = context canceled", true},
		{"closed admission", "rpc error: code = Unknown desc = raft admission is closed", true},
		{"local stale", raftadmission.ErrStale.Error(), true},
		{"unavailable", "rpc error: code = Unavailable desc = transport is closing", true},
		{"unsupported", "", false},
		{"other peer failure", "rpc error: code = Unknown desc = invalid metadata", false},
		{"missing method", "rpc error: code = Unimplemented desc = GetPrepareEvidenceState", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := v4CapabilityRefusal(tc.detail)
			checkV4ReservationRefusal(t, refusal, false, false)
			checkV4ReservationRefusal(t, refusal, true, tc.retry)
		})
	}
}

// The same leader check runs before and after committing the window.
// The wire status alone cannot indicate which check failed.
func TestV4ReservationLostAfterCommit(t *testing.T) {
	const reserve = "reserve dedicated TSO window: "
	for _, tc := range []struct {
		name    string
		code    codes.Code
		message string
	}{
		{"canceled", codes.Canceled, reserve + "tso verify leader term: context canceled"},
		{"deadline", codes.DeadlineExceeded, reserve + "tso verify leader term: context deadline exceeded"},
		{"follower", codes.FailedPrecondition, reserve + kv.ErrTSONotLeader.Error()},
		{"new term", codes.FailedPrecondition, reserve + "tso leader term changed: expected=1 current=2 state=Leader: " + kv.ErrTSONotLeader.Error()},
		{"connection lost", codes.Unavailable, "transport is closing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := status.Error(tc.code, tc.message)
			checkV4ReservationRefusal(t, err, false, tc.code != codes.DeadlineExceeded)
			checkV4ReservationRefusal(t, err, true, true)
			checkV4LostProposal(t, err)
			checkV4LostProposal(t, errors.WithStack(status.Error(tc.code, err.Error())))
			for _, phaseD := range []bool{false, true} {
				for _, prior := range [][]error{nil, {raftadmission.ErrStale}, {status.Error(codes.Unavailable, "disconnected"), raftadmission.ErrStale}} {
					synctest.Test(t, func(t *testing.T) {
						checkV4LostActivation(t, phaseD, prior, err)
					})
				}
			}
		})
	}
}

// The last term check may lose a window in the very RPC that made the
// marker active. A second, successful reservation must not mask it.
func checkV4LostActivation(t *testing.T, phaseD bool, prior []error, refusal error) {
	t.Helper()
	state := kv.NewTSOStateMachine(kv.NewHLC())
	if phaseD {
		require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	}
	applyV4ReservationEnd(t, state, 42)
	calls := 0
	caller, leader := newV4ReservationPeers(t, phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls <= len(prior) {
			return true, prior[calls-1]
		}
		if calls == len(prior)+1 {
			if phaseD {
				require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), 50)))
				require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 50)))
			} else {
				require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
			}
			applyV4ReservationEnd(t, state, 51)
			return true, refusal
		}
		r.PhaseDFloor, r.PreviousAllocationFloor, r.Timestamp = state.PhaseDFloor(), 51, 52
		applyV4ReservationEnd(t, state, 52)
		return true, nil
	})
	if !phaseD {
		leader.cutoverFloor = 50
	}
	floor, err := requestV4DedicatedTimestamp(t.Context(), caller, leader, phaseD)
	require.ErrorIs(t, err, refusal)
	if len(prior) > 1 {
		require.ErrorIs(t, err, prior[0])
	}
	require.Zero(t, floor)
	require.Equal(t, len(prior)+1, calls)
	require.Equal(t, uint64(51), state.AllocationFloor())
	require.Equal(t, phaseD, state.PhaseDActive())
	require.True(t, state.CutoverActive())
}

func TestV4ReservationLostNativeResult(t *testing.T) {
	const reserve = "reserve dedicated TSO window: "
	leader := kv.ErrTSONotLeader.Error() + "\n"
	lost := "native result admission expired: " + raftadmission.ErrStale.Error() + ": " + raftengine.ErrLeadershipLost.Error()
	for _, step := range []struct {
		name   string
		stage  string
		joined string
	}{
		{"allocation", "tso commit allocation floor: ", leader + "tso commit allocation floor: "},
		{"cutover", "tso commit cutover marker: ", leader + "tso commit cutover marker: "},
		{"pending", "commit pending phase D: ", "commit pending phase D: " + leader},
		{"Phase D", "tso commit phase-D marker: ", leader + "tso commit phase-D marker: "},
	} {
		t.Run(step.name, func(t *testing.T) {
			for _, cause := range []struct {
				name   string
				code   codes.Code
				detail string
			}{
				{"revalidation", codes.FailedPrecondition, step.joined + lost},
				{"wrapped revalidation", codes.FailedPrecondition, step.joined + "kv: dynamic wrapped propose: " + lost},
				{"wrapped cancellation", codes.Canceled, step.stage + "kv: dynamic wrapped propose: context canceled"},
				{"leader lost", codes.FailedPrecondition, step.joined + raftengine.ErrLeadershipLost.Error()},
				{"canceled", codes.Canceled, step.stage + context.Canceled.Error()},
				{"deadline", codes.DeadlineExceeded, step.stage + context.DeadlineExceeded.Error()},
				{"joined cancellation", codes.Canceled, step.joined + context.Canceled.Error()},
				{"unknown", codes.FailedPrecondition, step.joined + kv.ErrTransactionOutcomeUnknown.Error()},
			} {
				t.Run(cause.name, func(t *testing.T) {
					refusal := status.Error(cause.code, reserve+cause.detail)
					// The submitted entry might not be visible when the call returns.
					checkV4ReservationRefusal(t, refusal, false, false)
					checkV4ReservationRefusal(t, refusal, true, false)
					checkV4LostProposal(t, refusal)
					checkV4LostProposal(t, errors.WithStack(status.Error(cause.code, refusal.Error())))
				})
			}
			// Only the native refusal proves cancellation preceded the append.
			for _, stage := range []string{step.stage, step.joined} {
				prefix := reserve + stage + "kv: dynamic wrapped propose: " + raftengine.ErrNativeAdmissionDenied.Error() + ": "
				canceled := status.Error(codes.Canceled, prefix+context.Canceled.Error())
				timeout := status.Error(codes.DeadlineExceeded, prefix+context.DeadlineExceeded.Error())
				checkV4ReservationRefusal(t, canceled, false, true)
				checkV4ReservationRefusal(t, canceled, true, true)
				checkV4ReservationRefusal(t, timeout, false, false)
				checkV4ReservationRefusal(t, timeout, true, true)
				checkV4ReservationRefusal(t, status.Error(codes.Canceled, prefix+"unknown result"), true, false)
			}
			// The native follower check runs before append.
			rejected := status.Error(codes.FailedPrecondition, reserve+step.joined+"kv: dynamic wrapped propose: etcd raft engine is not leader")
			checkV4ReservationRefusal(t, rejected, false, true)
			checkV4ReservationRefusal(t, rejected, true, true)
		})
	}
	read := status.Error(codes.FailedPrecondition, reserve+"tso fence leader term: "+leader+lost)
	checkV4ReservationRefusal(t, read, false, true)
	checkV4ReservationRefusal(t, read, true, true)
}

func TestV4ReservationBeforeAppend(t *testing.T) {
	const prefix = "reserve dedicated TSO window: "
	const floor = "tso commit allocation floor: "
	native := raftengine.ErrNativeAdmissionDenied.Error() + ": "
	for _, tc := range []struct {
		cause string
		retry bool
	}{
		// BindProposal returns the refusal directly before enqueue.
		// The engine loop adds the native mark only before its action.
		{raftadmission.ErrClosed.Error(), true},
		{raftadmission.ErrStale.Error(), true},
		{native + raftadmission.ErrClosed.Error(), true},
		{native + raftadmission.ErrStale.Error(), true},
		{raftengine.ErrStaleAdmissionTerm.Error(), true},
		{raftengine.ErrNotLeader.Error(), true},
		{raftengine.ErrLeadershipTransferInProgress.Error(), true},
		{"etcd raft engine is not leader", true},
		{"etcd raft leadership transfer is in progress", true},
		{raftengine.ErrNativeAdmissionDenied.Error(), false},
		{raftengine.ErrLeadershipLost.Error(), false},
		{"invalid payload", false},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			for _, wrapper := range []string{"", "kv: dynamic wrapped propose: "} {
				// Leadership may also change before the allocator maps the error.
				for _, err := range []error{
					status.Error(codes.Unavailable, prefix+floor+wrapper+tc.cause),
					status.Error(codes.FailedPrecondition, prefix+kv.ErrTSONotLeader.Error()+"\n"+floor+wrapper+tc.cause),
				} {
					checkV4ReservationRefusal(t, err, false, tc.retry)
					checkV4ReservationRefusal(t, err, true, tc.retry)
				}
			}
		})
	}
}

func checkV4LostProposal(t *testing.T, refusal error) {
	t.Helper()
	disconnect := status.Error(codes.Unavailable, "previous reservation disconnected")
	for _, phaseD := range []bool{false, true} {
		// Include a single logical tick after an existing reservation.
		for _, window := range []struct {
			before, end  uint64
			attempt      int
			disconnected bool
		}{
			{0, 10, 1, false}, {10, 11, 1, false}, {10, 11, 2, false}, {10, 11, 3, false},
			// A lost first call can apply inside a later failed RPC,
			// even if another refusal intervenes. Keep both causes.
			{10, 11, 2, true}, {10, 11, 3, true},
		} {
			synctest.Test(t, func(t *testing.T) {
				state := newV4ReservationState(t, phaseD)
				if window.before != 0 {
					applyV4ReservationEnd(t, state, window.before)
				}
				calls := 0
				floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
					calls++
					if calls == 1 && window.disconnected {
						return true, disconnect
					}
					if calls < window.attempt {
						return true, raftadmission.ErrStale
					}
					if calls == window.attempt {
						applyV4ReservationEnd(t, state, window.end)
						return true, refusal
					}
					// A new, valid window would hide the first lost result.
					r.PreviousAllocationFloor, r.Timestamp = window.end, window.end+1
					applyV4ReservationEnd(t, state, window.end+1)
					return true, nil
				})
				require.ErrorIs(t, err, refusal)
				if window.disconnected {
					require.ErrorIs(t, err, disconnect)
				}
				require.Zero(t, floor)
				require.Equal(t, window.attempt, calls)
				require.Equal(t, window.end, state.AllocationFloor())
			})
		}
	}
}

// Exercise the same group-zero projection as the split. Only the RPC result
// and timing of the local generation change are controlled by the test.
func v4ReservationDomain(t *testing.T) (*clusterbootstrap.BootstrapDomain, func(uint64)) {
	t.Helper()
	const id = noderuntime.DedicatedTSORaftGroupID
	node := peersession.Node{Cluster: raftbootstrap.UUID{1}, Member: 1, Address: "peer.test:9001", Key: raftbootstrap.Digest{1}}
	versions := raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1}
	owner, err := peersession.NewOwner(peersession.Config{
		Local: node, Versions: versions,
		Provisioned: []peersession.Provision{{Node: node, Groups: []uint64{id}}},
	})
	require.NoError(t, err)
	t.Cleanup(owner.Close)
	group := peersession.Group{
		ID: id, Generation: 1, Minimum: versions, State: peersession.Intact, Stage: peersession.ControlReady,
		Configuration: raftbootstrap.Configuration{
			Index: 1, State: raftbootstrap.ConfState{Voters: []uint64{node.Member}},
			Members: []raftbootstrap.Member{{ID: node.Member, Address: node.Address, PublicKeyDigest: node.Key}},
		},
	}
	require.NoError(t, owner.UpdateGroup(group))
	domain := &clusterbootstrap.BootstrapDomain{Owners: map[uint64]*peersession.Owner{id: owner}}
	return domain, func(next uint64) {
		if next == 0 {
			owner.Close()
		} else if next != group.Generation {
			group.Generation = next
			require.NoError(t, owner.UpdateGroup(group))
		}
	}
}

func TestV4ReservationSessionChange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
		next    []uint64
		retry   bool
	}{
		{"rotated during handshake", peersession.ErrDenied, []uint64{2}, true},
		{"stable denial", peersession.ErrDenied, []uint64{1}, false},
		{"stable after rotation", peersession.ErrDenied, []uint64{2, 2}, false},
		{"two rotations", peersession.ErrDenied, []uint64{2, 3}, true},
		{"two rotations in one handshake", peersession.ErrDenied, []uint64{3}, true},
		{"stable after skipped generation", peersession.ErrDenied, []uint64{3, 3}, false},
		{"owner closed", peersession.ErrDenied, []uint64{0}, false},
		{"remote denial", status.Error(codes.PermissionDenied, peersession.ErrDenied.Error()), []uint64{2}, false},
		{"outcome unknown", errors.Join(peersession.ErrDenied, kv.ErrTransactionOutcomeUnknown), []uint64{2}, false},
		{"invalid reply", peersession.ErrFormat, []uint64{2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					state := newV4ReservationState(t, phaseD)
					domain, publish := v4ReservationDomain(t)
					start := time.Now()
					calls := 0
					parent, cancel := context.WithTimeout(t.Context(), 3*time.Second)
					defer cancel()
					deadline, _ := parent.Deadline()
					caller, leader := newV4ReservationPeers(t, phaseD, state, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
						require.Equal(t, time.Duration(calls)*100*time.Millisecond, time.Since(start))
						calls++
						until, ok := ctx.Deadline()
						require.True(t, ok)
						require.Equal(t, deadline, until)
						if calls <= len(tc.next) {
							publish(tc.next[calls-1])
							return true, errors.WithStack(tc.refusal)
						}
						applyV4ReservationEnd(t, state, 10)
						return true, nil
					})
					caller.sessionGeneration = v4TSOGenerationReader(t, domain)
					require.Equal(t, uint64(1), caller.sessionGeneration())
					_, err := requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
					require.Equal(t, tc.next[len(tc.next)-1], caller.sessionGeneration())
					if tc.retry {
						require.NoError(t, err)
						require.Equal(t, len(tc.next)+1, calls)
					} else {
						require.ErrorIs(t, err, tc.refusal)
						require.Equal(t, len(tc.next), calls)
					}
				})
			}
		})
	}
}

func TestV4ReservationMembershipProbe(t *testing.T) {
	const prefix = "reserve dedicated TSO window: check phase-D protocol: group 1 membership unavailable: "
	for _, tc := range []struct {
		cause string
		retry bool
	}{
		{context.Canceled.Error(), true},
		{context.DeadlineExceeded.Error(), true},
		{"<nil>", false}, // An empty configuration with no inspection error.
		{"invalid peer configuration", false},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			refusal := status.Error(codes.Unavailable, prefix+tc.cause+": "+kv.ErrTSOProtocolUnsupported.Error())
			checkV4ReservationRefusal(t, refusal, false, false)
			checkV4ReservationRefusal(t, refusal, true, tc.retry)
		})
	}
}

func TestV4ReservationShardSetup(t *testing.T) {
	for _, tc := range []struct {
		reason string
		retry  bool
	}{
		{"has no raft engine", false},
		{"has no local store", false},
		{"has no known leader", true},
		{"invalid read fence", false},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			group := &kv.ShardGroup{}
			if tc.reason != "has no local store" {
				group.Store = store.NewMVCCStore()
			}
			if tc.reason != "has no raft engine" {
				engine := &raftenginetest.StubEngine{}
				engine.StateValue = raftengine.StateFollower
				if tc.reason == "invalid read fence" {
					engine.StateValue, engine.ReadErr = raftengine.StateLeader, errors.New(tc.reason)
				}
				group.Engine = engine
			}
			shards := kv.NewShardStore(nil, map[uint64]*kv.ShardGroup{17: group})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })
			_, err := shards.GlobalCommittedTimestampFloor(t.Context())
			require.ErrorIs(t, err, kv.ErrTSOCommitFloorUnavailable)
			require.ErrorContains(t, err, tc.reason)
			refusal := status.Error(codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: "+err.Error())
			checkV4ReservationRefusal(t, refusal, false, tc.retry)
			checkV4ReservationRefusal(t, refusal, true, tc.retry)
		})
	}
}

func TestV4ReservationLocalWatermarkDeadline(t *testing.T) {
	// ReadIndex errors are rendered into the floor error by the shard store.
	// Exercise that path to keep the status text in sync with the local leader.
	for _, tc := range []struct {
		name         string
		readErr      error
		retryCutover bool
	}{
		{"deadline", context.DeadlineExceeded, false},
		{"timeout before ReadIndex", fmt.Errorf("%w: %w", raftengine.ErrNativeAdmissionDenied, context.DeadlineExceeded), false},
		{"transfer", raftengine.ErrLeadershipTransferInProgress, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := &raftenginetest.StubEngine{}
			engine.StateValue, engine.ReadErr = raftengine.StateLeader, tc.readErr
			shards := kv.NewShardStore(nil, map[uint64]*kv.ShardGroup{
				1: {Engine: engine, Store: store.NewMVCCStore()},
			})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })
			_, err := shards.GlobalCommittedTimestampFloor(t.Context())
			require.ErrorIs(t, err, kv.ErrTSOCommitFloorUnavailable)
			require.ErrorContains(t, err, tc.readErr.Error())
			refusal := status.Error(codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: "+err.Error())
			checkV4ReservationRefusal(t, refusal, false, tc.retryCutover)
			checkV4ReservationRefusal(t, refusal, true, true)
		})
	}
}

func TestV4ReservationWatermarkDeadline(t *testing.T) {
	const prefix = "reserve dedicated TSO window: tso initialize leader term commit floor: read data group 1 leader peer watermark: "
	for _, timeout := range []string{
		context.DeadlineExceeded.Error(),
		status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error()).Error(),
		status.Error(codes.Unknown, context.DeadlineExceeded.Error()).Error(),
		status.Error(codes.Unknown, raftengine.ErrNativeAdmissionDenied.Error()+": "+context.DeadlineExceeded.Error()).Error(),
	} {
		t.Run(timeout, func(t *testing.T) {
			refusal := status.Error(codes.Unavailable, prefix+timeout+": "+kv.ErrTSOCommitFloorUnavailable.Error())
			checkV4ReservationRefusal(t, refusal, false, false)
			checkV4ReservationRefusal(t, refusal, true, true)
		})
	}
}

func TestV4ReservationRemoteRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    codes.Code
		message string
		retry   bool
	}{
		{"unknown data leader", codes.FailedPrecondition, "reserve dedicated TSO window: check phase-D protocol: leader not found", true},
		{"resume active data fence", codes.FailedPrecondition, "reserve dedicated TSO window: resume active phase-D data fence: leader not found", true},
		{"control group", codes.FailedPrecondition, "reserve dedicated TSO window: check phase-D protocol: prepare evidence control group 2: leader not found", true},
		{"joined term", codes.FailedPrecondition, "reserve dedicated TSO window: tso fence leader term: tso: not leader\nleadership lost", true},
		{"leader revalidation", codes.FailedPrecondition, "reserve dedicated TSO window: check active phase-D protocol: leader not found", true},
		{"TSO election", codes.FailedPrecondition, "reserve dedicated TSO window: tso: not leader", true},
		{"transport unavailable", codes.Unavailable, "transport is closing", true},
		{"typed watermark violation", codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: tso commit floor: group 1: read data group 1 leader 127.0.0.1:9001 watermark: rpc error: code = InvalidArgument desc = invalid peer session record: " + kv.ErrTSOCommitFloorUnavailable.Error(), false},
		{"public watermark violation", codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: read data group 1 leader peer watermark: rpc error: code = FailedPrecondition desc = group watermark requires a group-aware store: " + kv.ErrTSOCommitFloorUnavailable.Error(), false},
		{"watermark election", codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: read data group 1 leader peer watermark: rpc error: code = Unavailable desc = group watermark unavailable: " + kv.ErrTSOCommitFloorUnavailable.Error(), true},
		{"renewal", codes.Unavailable, "reserve dedicated TSO window: tso reserve local batch: " + kv.ErrCeilingExpired.Error(), true},
		{"Phase D renewal", codes.Unavailable, "reserve dedicated TSO window: tso reserve phase-D window: " + kv.ErrCeilingExpired.Error(), true},
		{"closed inspection", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 2: rpc error: code = Unknown desc = " + raftadmission.ErrClosed.Error(), true},
		{"stale inspection", codes.Unavailable, "reserve dedicated TSO window: check active phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = " + raftadmission.ErrStale.Error(), true},
		{"bad watermark", codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: tso commit floor: group 1: data group 1 leader 127.0.0.1:9001 returned unfenced watermark for group 2: " + kv.ErrTSOCommitFloorUnavailable.Error() + "\n" + kv.ErrTSOProtocolUnsupported.Error(), false},
		{"prepare marker", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: invalid prepare evidence marker: txn meta invalid", false},
		{"admission fence", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 2: invalid prepare admission fence: txn meta invalid", false},
		{"no control receipt", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: prepare evidence control group 1: " + kv.ErrTSOProtocolUnsupported.Error(), false},
		{"peer canceled", codes.Canceled, "leadership changed", true},
		{"peer aborted", codes.Aborted, "retry reservation", true},
		{"activation pending", codes.ResourceExhausted, kv.ErrTSOPhaseDActivationPending.Error(), true},
		{"unknown allocator failure", codes.Unavailable, "reserve dedicated TSO window: unexpected state", false},
		{"peer connection", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unavailable desc = transport is closing", true},
		{"native election", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: etcd raft engine is not leader", true},
		{"local transfer", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: etcd raft leadership transfer is in progress", true},
		{"peer transfer", codes.Unavailable, "reserve dedicated TSO window: check active phase-D protocol: inspect prepare evidence group 2: rpc error: code = Unknown desc = etcd raft leadership transfer is in progress", true},
		{"peer pending", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = " + kv.ErrTSOPhaseDActivationPending.Error(), true},
		{"peer restored", codes.Unavailable, "reserve dedicated TSO window: prepare data groups for phase D: inspect prepare evidence group 1: rpc error: code = Unknown desc = prepare evidence store restored during inspection: " + kv.ErrTSOPhaseDActivationPending.Error(), true},
		{"invalid pending", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = invalid pending marker", false},
		{"remote corrupt marker", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = invalid prepare evidence marker: txn meta invalid", false},
		{"peer election", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = not leader", true},
		{"floor election", codes.Unavailable, "reserve dedicated TSO window: tso initialize leader term commit floor: " + kv.ErrTSOCommitFloorUnavailable.Error(), true},
		{"stale admission term", codes.Unavailable, "reserve dedicated TSO window: prepare evidence control group 2: " + raftengine.ErrStaleAdmissionTerm.Error(), true},
		{"inspection leadership lost", codes.Unavailable, "reserve dedicated TSO window: check phase-D protocol: inspect prepare evidence group 1: rpc error: code = Unknown desc = " + raftengine.ErrLeadershipLost.Error(), true},
		{"secondary transport error", codes.Unavailable, "reserve dedicated TSO window: invalid state\n" + raftengine.ErrLeadershipLost.Error(), false},
		{"cutover marker missing", codes.Unavailable, "reserve dedicated TSO window: tso cutover proposal committed without applied marker", false},
		{"pending marker missing", codes.Unavailable, "reserve dedicated TSO window: pending phase-D proposal committed without applied marker", false},
		{"phase D marker missing", codes.Unavailable, "reserve dedicated TSO window: tso phase-D proposal committed without applied marker", false},
		{"closed", codes.Unknown, "raft admission is closed", true},
		{"revoked", codes.Unknown, "raft admission handle is stale", true},
		{"missing gate", codes.FailedPrecondition, "reserve dedicated TSO window: tso: phase-D activation gate is required", false},
		{"unrelated unknown", codes.Unknown, "unrelated: raft admission is closed", false},
		{"wrong status", codes.Unknown, "leader not found", false},
		{"untyped", codes.Unknown, "invalid configuration", false},
		{"different cause", codes.FailedPrecondition, "resume: invalid leader not found", false},
		{"unrelated suffix", codes.FailedPrecondition, "leader not found: invalid protocol", false},
		{"secondary cause", codes.FailedPrecondition, "activation gate required\nleader not found", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := status.Error(tc.code, tc.message)
			checkV4ReservationRefusal(t, refusal, false, tc.retry)
			checkV4ReservationRefusal(t, refusal, true, tc.retry)
		})
	}
}

func v4ReservationRefusalForms(refusal error) []error {
	if v4ReservationRemoteStatus(refusal) == nil {
		return []error{refusal}
	}
	// A wrapped handler can emit the inner status as the wire message.
	wrapped := errors.WithStack(status.Error(status.Code(refusal), refusal.Error()))
	return []error{refusal, wrapped}
}

func checkV4ReservationRefusal(t *testing.T, refusal error, phaseD, retry bool) {
	t.Helper()
	for _, wire := range v4ReservationRefusalForms(refusal) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			calls := 0
			parent, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			deadline, _ := parent.Deadline()
			floor, err := runV4ReservationProbe(t, parent, phaseD, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
				calls++
				until, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, deadline, until)
				if calls == 1 {
					time.Sleep(5 * time.Second)
					return true, wire
				}
				return true, nil
			})
			if !retry {
				require.Equal(t, 5*time.Second, time.Since(start))
				require.ErrorIs(t, err, wire)
				require.Zero(t, floor)
				require.Equal(t, 1, calls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Equal(t, 5100*time.Millisecond, time.Since(start))
			if phaseD {
				require.Equal(t, uint64(9), floor)
			} else {
				require.Zero(t, floor)
			}
		})
	}
}

func runV4ReservationProbe(t *testing.T, parent context.Context, phaseD bool,
	call func(context.Context, *pb.GetTimestampResponse) (bool, error),
) (uint64, error) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	return runV4ReservationWithState(t, parent, phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
		handled, err := call(ctx, r)
		if handled && err == nil {
			// Bound the fixture's windows independently of the reply under test.
			applyV4ReservationEnd(t, state, 11)
		}
		return handled, err
	})
}

func newV4ReservationState(t *testing.T, phaseD bool) *kv.TSOStateMachine {
	t.Helper()
	state := kv.NewTSOStateMachine(kv.NewHLC())
	require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	if phaseD {
		require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 9)))
	}
	return state
}

func applyV4ReservationEnd(t *testing.T, state *kv.TSOStateMachine, end uint64) {
	t.Helper()
	require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), end)))
	require.Equal(t, end, state.AllocationFloor())
}

func runV4ReservationWithState(t *testing.T, parent context.Context, phaseD bool, state *kv.TSOStateMachine,
	call func(context.Context, *pb.GetTimestampResponse) (bool, error),
) (uint64, error) {
	t.Helper()
	caller, leader := newV4ReservationPeers(t, phaseD, state, call)
	return requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
}

func newV4ReservationPeers(t *testing.T, phaseD bool, state *kv.TSOStateMachine,
	call func(context.Context, *pb.GetTimestampResponse) (bool, error),
) (v4DedicatedTSOPeer, v4DedicatedTSOPeer) {
	t.Helper()
	leader := v4DedicatedTSOPeer{
		identity: &multiEnablementIdentity{id: "owner", address: "owner"}, state: state,
		runtime: &clusterbootstrap.GroupRuntime{GroupRuntime: &noderuntime.GroupRuntime{Engine: &mainTSOEngine{state: raftengine.StateLeader}}},
	}
	caller := v4DedicatedTSOPeer{
		identity: &multiEnablementIdentity{id: "caller"}, network: &clusterbootstrap.BootstrapNetwork{},
		sessionGeneration: func() uint64 { return 1 },
	}
	caller.network.Startup = func(ctx context.Context, group uint64, address, method string, in, out any) (bool, error) {
		require.Equal(t, uint64(noderuntime.DedicatedTSORaftGroupID), group)
		require.Equal(t, leader.identity.address, address)
		require.Equal(t, pb.Distribution_GetTimestamp_FullMethodName, method)
		req := testutil.RequireType[*pb.GetTimestampRequest](t, in)
		require.Equal(t, uint32(1), req.GetCount())
		require.Zero(t, req.GetReservationProtocolVersion())
		require.Zero(t, req.GetMinTimestamp())
		require.True(t, req.GetActivateCutover())
		require.Equal(t, phaseD, req.GetActivatePhaseD())
		response := testutil.RequireType[*pb.GetTimestampResponse](t, out)
		require.Zero(t, response.GetTimestamp())
		response.Timestamp, response.Count = 10, 1
		response.CommittedByDedicatedTso, response.CutoverActive = true, true
		if phaseD {
			response.PhaseDActive, response.PhaseDFloor, response.PreviousAllocationFloor = true, 9, 9
		}
		return call(ctx, response)
	}
	return caller, leader
}

// Begin before cutover, before Phase D or after activation. All three
// timing probes use a single timestamp at 10 with a previous floor of 9.
func newV4TimingState(t *testing.T, phaseD, active bool) *kv.TSOStateMachine {
	t.Helper()
	if active {
		state := newV4ReservationState(t, true)
		applyV4ReservationEnd(t, state, 9)
		return state
	}
	state := kv.NewTSOStateMachine(kv.NewHLC())
	applyV4ReservationEnd(t, state, 8)
	if phaseD {
		require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	}
	return state
}

func issueV4TimedReservation(t *testing.T, state *kv.TSOStateMachine, phaseD bool) {
	t.Helper()
	if !phaseD {
		require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	} else if !state.PhaseDActive() {
		require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), 9)))
		require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 9)))
	}
	applyV4ReservationEnd(t, state, 10)
}

func TestV4ReservationKeepsRPCDeadline(t *testing.T) {
	inspection := func(stage string) error {
		inner := status.FromContextError(context.DeadlineExceeded).Err()
		group := errors.Wrap(inner, "inspect prepare evidence group 1")
		return status.Convert(errors.Wrap(errors.Wrap(group, stage), "reserve dedicated TSO window")).Err()
	}
	for _, tc := range []struct {
		name           string
		phaseD, active bool
		parent         time.Duration
		budget         time.Duration
		transient      error
		inspection     time.Duration
		refusals       int
		successAt      time.Duration
	}{
		{"cutover", false, false, time.Minute, 15 * time.Second, raftadmission.ErrClosed, time.Second, 2, 4 * time.Second},
		{"peer session canceled", false, false, time.Minute, 15 * time.Second, status.Error(codes.Canceled, "leadership changed"), time.Second, 2, 4 * time.Second},
		{"local session canceled", true, true, time.Minute, 46300 * time.Millisecond, context.Canceled, time.Second, 2, 4 * time.Second},
		{"phase D", true, false, time.Minute, 46300 * time.Millisecond, inspection("check phase-D protocol"), 5 * time.Second, 2, 16 * time.Second},
		{"phase D retry after 15 seconds", true, true, time.Minute, 46300 * time.Millisecond, inspection("check active phase-D protocol"), 5 * time.Second, 3, 16 * time.Second},
		{"earlier parent", true, true, 3 * time.Second, 3 * time.Second, raftadmission.ErrStale, 500 * time.Millisecond, 2, 2 * time.Second},
		{"earlier cutover parent", false, false, 3 * time.Second, 3 * time.Second, raftadmission.ErrClosed, 500 * time.Millisecond, 2, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithTimeout(t.Context(), tc.parent)
				defer cancel()
				start := time.Now()
				want := start.Add(tc.budget)
				var attempts []context.Context
				state := newV4TimingState(t, tc.phaseD, tc.active)
				caller, leader := newV4ReservationPeers(t, tc.phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
					require.NoError(t, ctx.Err())
					require.Equal(t, tc.phaseD, state.CutoverActive())
					require.Equal(t, tc.active, state.PhaseDActive())
					end, ok := ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, min(15*time.Second, time.Until(want)), time.Until(end))
					// The fixed success time below must not mask a missing wait.
					require.Equal(t, time.Duration(len(attempts))*(tc.inspection+100*time.Millisecond), time.Since(start))
					if len(attempts) > 0 {
						require.ErrorIs(t, attempts[len(attempts)-1].Err(), context.Canceled)
					}
					attempts = append(attempts, ctx)
					if len(attempts) <= tc.refusals {
						time.Sleep(tc.inspection)
						return true, errors.WithStack(tc.transient)
					}
					time.Sleep(time.Until(start.Add(tc.successAt)))
					issueV4TimedReservation(t, state, tc.phaseD)
					r.PreviousAllocationFloor = 9
					return true, nil
				})
				if !tc.phaseD {
					leader.cutoverFloor = 9
				}
				floor := reserveV4DedicatedTimestamp(t, parent, caller, leader, tc.phaseD)
				require.Equal(t, tc.successAt, time.Since(start))
				require.Len(t, attempts, tc.refusals+1)
				require.ErrorIs(t, attempts[len(attempts)-1].Err(), context.Canceled)
				require.NoError(t, parent.Err())
				if tc.phaseD {
					require.Equal(t, uint64(9), floor)
				} else {
					require.Zero(t, floor)
				}
			})
		})
	}
}

func TestV4ReservationDeadlineDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 20 * time.Millisecond
		parent, cancel := context.WithTimeout(t.Context(), budget)
		defer cancel()
		start := time.Now()
		calls := 0
		floor, err := runV4ReservationProbe(t, parent, true, func(context.Context, *pb.GetTimestampResponse) (bool, error) {
			calls++
			if calls == 1 {
				return true, raftadmission.ErrStale
			}
			return true, nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, floor)
		require.Equal(t, 1, calls)
		require.Equal(t, budget, time.Since(start))
	})
}

func TestV4ReservationParentInterruptsRPC(t *testing.T) {
	for _, phaseD := range []bool{false, true} {
		for _, cancelAt := range []int{1, 2, 3} {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				calls := 0
				start := time.Now()
				floor, err := runV4ReservationProbe(t, parent, phaseD, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
					calls++
					require.NoError(t, ctx.Err())
					if calls < cancelAt {
						return true, raftadmission.ErrStale
					}
					time.AfterFunc(20*time.Millisecond, cancel)
					<-ctx.Done()
					require.ErrorIs(t, ctx.Err(), context.Canceled)
					return true, ctx.Err()
				})
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, floor)
				require.Equal(t, cancelAt, calls)
				require.Equal(t, time.Duration(cancelAt-1)*100*time.Millisecond+20*time.Millisecond, time.Since(start))
			})
		}
	}
}

func TestV4ReservationCanceledDuringBackoff(t *testing.T) {
	for _, phaseD := range []bool{false, true} {
		for _, wantCalls := range []int{0, 1, 2} {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				calls, lookups := 0, 0
				requested := time.Now()
				if wantCalls == 0 {
					cancel()
				}
				caller, leader := newV4ReservationPeers(t, phaseD, newV4ReservationState(t, phaseD), func(context.Context, *pb.GetTimestampResponse) (bool, error) {
					calls++
					if calls == wantCalls {
						const delay = 20 * time.Millisecond
						requested = time.Now().Add(delay)
						time.AfterFunc(delay, cancel)
					}
					return true, raftadmission.ErrStale
				})
				caller.sessionGeneration = func() uint64 {
					lookups++
					return 1
				}
				floor, err := requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
				require.ErrorIs(t, err, context.Canceled)
				if wantCalls != 0 {
					require.ErrorIs(t, err, raftadmission.ErrStale)
				}
				require.Zero(t, floor)
				require.Equal(t, wantCalls, calls)
				require.Equal(t, wantCalls, lookups)
				require.Equal(t, requested, time.Now())
			})
		}
	}
}

func TestV4ReservationStopsOnLostResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remote bool
	}{
		{"caller", false},
		{"receiver", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					checkV4LostResult(t, phaseD, tc.remote)
				})
			}
		})
	}
}

func checkV4LostResult(t *testing.T, phaseD, remote bool) {
	t.Helper()
	calls := 0
	var cause error
	floor, err := runV4ReservationProbe(t, t.Context(), phaseD, func(ctx context.Context, reply *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls > 1 {
			return true, nil
		}
		_, lost := clusterbootstrap.RunBootstrapStartupControl(ctx, nil,
			func(context.Context, any) (any, error) { return reply, nil },
			func(original error) error {
				require.NoError(t, original)
				return raftadmission.ErrStale
			})
		require.ErrorIs(t, lost, raftadmission.ErrStale)
		require.ErrorIs(t, lost, kv.ErrTransactionOutcomeUnknown)
		cause = lost
		if remote {
			// gRPC preserves the status and text, but loses the Go sentinels.
			cause = errors.WithStack(status.Convert(lost).Err())
			require.NotErrorIs(t, cause, kv.ErrTransactionOutcomeUnknown)
			require.NotErrorIs(t, cause, raftadmission.ErrStale)
			require.ErrorContains(t, cause, raftadmission.ErrStale.Error())
		}
		return true, cause
	})
	require.Equal(t, 1, calls)
	require.ErrorIs(t, err, cause)
	require.Equal(t, codes.Unknown, status.Code(err))
	require.Zero(t, floor)
}

// Model an earlier parent timer whose cancellation goroutine has not
// run yet. A context deadline can expire before Done is closed.
type v4PendingDeadline struct {
	context.Context
	at time.Time
}

func (p v4PendingDeadline) Deadline() (time.Time, bool) { return p.at, true }

func TestV4ReservationDeadlineDuringGenerationLookup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		until     time.Duration
		wantCalls int
		refused   error
		late      time.Duration
	}{
		{"initial", 20 * time.Millisecond, 0, raftadmission.ErrStale, 0},
		{"retry", 120 * time.Millisecond, 1, raftadmission.ErrStale, 0},
		{"stable denial", 20 * time.Millisecond, 1, peersession.ErrDenied, 0},
		{"slow initial", 20 * time.Millisecond, 0, raftadmission.ErrStale, 100 * time.Millisecond},
		{"slow retry", 120 * time.Millisecond, 1, raftadmission.ErrStale, 100 * time.Millisecond},
		{"slow denial", 20 * time.Millisecond, 1, peersession.ErrDenied, 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					parent := v4PendingDeadline{Context: t.Context(), at: time.Now().Add(tc.until)}
					calls := 0
					caller, leader := newV4ReservationPeers(t, phaseD, newV4ReservationState(t, phaseD), func(context.Context, *pb.GetTimestampResponse) (bool, error) {
						calls++
						return true, tc.refused
					})
					caller.sessionGeneration = func() uint64 {
						if calls == tc.wantCalls {
							time.Sleep(time.Until(parent.at.Add(tc.late)))
						}
						return 1
					}
					floor, err := requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, tc.wantCalls, calls)
					require.Zero(t, floor)
					require.Equal(t, parent.at.Add(tc.late), time.Now())
					if tc.wantCalls != 0 {
						require.ErrorIs(t, err, tc.refused)
					}
				})
			}
		})
	}
}

func TestV4ReservationDeadlineBeforeNotification(t *testing.T) {
	for _, tc := range []struct {
		name      string
		until     time.Duration
		retry     bool
		wantCalls int
	}{
		{"before start", 0, false, 0},
		{"during RPC", time.Second, false, 1},
		{"before retry", 100 * time.Millisecond, true, 1},
		{"within retry", 20 * time.Millisecond, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					parent := v4PendingDeadline{Context: t.Context(), at: time.Now().Add(tc.until)}
					calls, lookups := 0, 0
					state := newV4ReservationState(t, phaseD)
					caller, leader := newV4ReservationPeers(t, phaseD, state, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
						calls++
						if tc.retry && calls == 1 {
							return true, raftadmission.ErrStale
						}
						time.Sleep(time.Until(parent.at))
						require.NoError(t, ctx.Err())
						applyV4ReservationEnd(t, state, 11)
						return true, nil
					})
					// A lookup also acquires the owner's non-cancelable lock.
					caller.sessionGeneration = func() uint64 {
						lookups++
						return 1
					}
					floor, err := requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, tc.wantCalls, lookups)
					require.Equal(t, tc.wantCalls, calls)
					require.Equal(t, parent.at, time.Now())
					require.Zero(t, floor)
				})
			}
		})
	}
}

func TestV4ReservationAcceptsNewWindowAboveBothFloors(t *testing.T) {
	floor, err := runV4ReservationProbe(t, t.Context(), true, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
		r.PreviousAllocationFloor = r.PhaseDFloor + 1
		r.Timestamp = r.PreviousAllocationFloor + 1
		return true, nil
	})
	require.NoError(t, err)
	require.Equal(t, uint64(9), floor)
}

func TestV4ReservationExpiresDuringRPC(t *testing.T) {
	for _, phaseD := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			parent, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			calls := 0
			floor, err := runV4ReservationProbe(t, parent, phaseD, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
				calls++
				<-ctx.Done()
				return true, nil
			})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Zero(t, floor)
			require.Equal(t, 1, calls)
			require.NoError(t, parent.Err())
		})
	}
}

func TestV4ReservationCutoverDoesNotRetryTimeout(t *testing.T) {
	for _, timeout := range []error{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "cutover timeout")} {
		calls := 0
		floor, err := runV4ReservationProbe(t, t.Context(), false, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
			require.NoError(t, ctx.Err())
			calls++
			if calls == 1 {
				return true, timeout
			}
			return true, nil
		})
		require.ErrorIs(t, err, timeout)
		require.Zero(t, floor)
		require.Equal(t, 1, calls)
	}
}

func TestV4ReservationRequiresFreshPhaseDMarker(t *testing.T) {
	// A new seal must leave a tick for legacy lock resolution. Pending
	// and active markers can outlive an RPC that never issued its window.
	for _, tc := range []struct {
		name       string
		failures   []error
		activateOn int
	}{
		{"first call", nil, 1},
		{"resume pending", []error{kv.ErrTSOPhaseDActivationPending}, 2},
		{"delayed marker", []error{status.Error(codes.Unavailable, "lost activation")}, 2},
		{"release failed", []error{kv.ErrTSONotLeader}, 1},
		{"refused after release", []error{kv.ErrTSONotLeader, raftadmission.ErrStale}, 1},
	} {
		for _, marker := range []uint64{42, 43} {
			t.Run(fmt.Sprintf("%s/marker=%d", tc.name, marker), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					state := newV4ReservationState(t, false)
					applyV4ReservationEnd(t, state, 42)
					calls := 0
					want := len(tc.failures) + 1
					floor, err := runV4ReservationWithState(t, t.Context(), true, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
						calls++
						require.LessOrEqual(t, calls, want)
						if calls == 1 {
							require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), marker)))
						}
						if calls == tc.activateOn {
							require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), marker)))
						}
						if calls < want {
							return true, tc.failures[calls-1]
						}
						r.PhaseDFloor, r.PreviousAllocationFloor, r.Timestamp = marker, marker, marker+1
						applyV4ReservationEnd(t, state, r.Timestamp)
						return true, nil
					})
					require.Equal(t, want, calls)
					if marker == 42 {
						require.ErrorContains(t, err, "invalid timestamp reservation")
						require.Zero(t, floor)
						return
					}
					require.NoError(t, err)
					require.Equal(t, marker, floor)
				})
			})
		}
	}
}

func TestV4ReservationActivatesAboveCutoverFloor(t *testing.T) {
	// The first Phase D reservation can raise the floor above a nonzero
	// cutover allocation. The activation receipt starts at marker+1.
	for _, tc := range []struct {
		previous, timestamp, end uint64
		valid                    bool
	}{
		{42, 51, 51, false},
		{49, 51, 51, false},
		{50, 51, 42, false}, // the seal alone does not commit its successor
		{50, 51, 50, false},
		{50, 51, 51, true},
		{50, 51, 52, true}, // a later window may have applied
		{50, 52, 52, false},
		{51, 52, 52, false},
	} {
		t.Run(fmt.Sprintf("previous=%d/timestamp=%d/end=%d", tc.previous, tc.timestamp, tc.end), func(t *testing.T) {
			state := newV4ReservationState(t, false)
			applyV4ReservationEnd(t, state, 42)
			calls := 0
			floor, err := runV4ReservationWithState(t, t.Context(), true, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
				calls++
				require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), 50)))
				require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 50)))
				require.Equal(t, uint64(42), state.AllocationFloor())
				if tc.end > 42 {
					applyV4ReservationEnd(t, state, tc.end)
				}
				r.PhaseDFloor, r.PreviousAllocationFloor, r.Timestamp = 50, tc.previous, tc.timestamp
				return true, nil
			})
			require.Equal(t, 1, calls)
			require.Equal(t, uint64(50), state.PhaseDFloor())
			require.Equal(t, tc.end, state.AllocationFloor())
			if !tc.valid {
				require.ErrorContains(t, err, "invalid timestamp reservation")
				require.Zero(t, floor)
				return
			}
			require.NoError(t, err)
			require.Equal(t, uint64(50), floor)
		})
	}
}

func TestV4ReservationChecksAppliedWindow(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		previous, timestamp, end uint64
		valid                    bool
	}{
		{"replay", 9, 10, 10, false},
		{"older window", 8, 9, 10, false},
		// An omitted proto3 floor is zero, even after a durable allocation.
		{"omitted previous floor", 0, 11, 11, false},
		{"stale previous floor", 9, 11, 11, false},
		{"past the durable end", 10, 12, 11, false},
		{"no allocation", 10, 11, 10, false},
		{"fresh", 10, 11, 11, true},
		{"physical clock jump", 10, 1 << kv.HLCLogicalBits, 1 << kv.HLCLogicalBits, true},
		{"intervening allocation", 11, 12, 12, true},
		{"later allocation", 10, 11, 12, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				state := newV4ReservationState(t, phaseD)
				applyV4ReservationEnd(t, state, 10)
				calls := 0
				floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
					calls++
					applyV4ReservationEnd(t, state, tc.end)
					r.PreviousAllocationFloor, r.Timestamp = tc.previous, tc.timestamp
					return true, nil
				})
				require.Equal(t, 1, calls)
				if tc.valid {
					require.NoError(t, err)
					require.Equal(t, state.PhaseDFloor(), floor)
				} else {
					require.ErrorContains(t, err, "invalid timestamp reservation")
					require.Zero(t, floor)
				}
			}
		})
	}
}

func TestV4ReservationLateApplyAfterDisconnect(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
	}{
		{"transport", status.Error(codes.Unavailable, "transport is closing")},
		{"peer cancellation", status.Error(codes.Canceled, context.Canceled.Error())},
		{"local cancellation", context.Canceled},
		{"peer deadline", status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())},
		{"local attempt deadline", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				if !phaseD && (status.Code(tc.refusal) == codes.DeadlineExceeded || errors.Is(tc.refusal, context.DeadlineExceeded)) {
					continue // Already terminal on cutover.
				}
				for _, interrupted := range []int{1, 2, 3} {
					for _, duringLookup := range []bool{false, true} {
						// A single timestamp may cross a physical HLC boundary.
						for _, w := range []struct{ before, end uint64 }{{10, 11}, {42, 43}, {42, 1 << kv.HLCLogicalBits}} {
							synctest.Test(t, func(t *testing.T) {
								checkV4LateApply(t, phaseD, tc.refusal, interrupted, duringLookup, w.before, w.end)
							})
						}
					}
				}
				for _, replay := range []bool{false, true} {
					synctest.Test(t, func(t *testing.T) {
						checkV4UnchangedAfterDisconnect(t, phaseD, tc.refusal, replay)
					})
				}
			}
		})
	}
}

func checkV4UnchangedAfterDisconnect(t *testing.T, phaseD bool, refusal error, replay bool) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	// The real quorum starts with a legacy allocation at 42.
	applyV4ReservationEnd(t, state, 42)
	parent, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	want, _ := parent.Deadline()
	calls := 0
	floor, err := runV4ReservationWithState(t, parent, phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, want, deadline)
		require.Equal(t, uint64(42), state.AllocationFloor())
		if calls == 1 {
			return true, refusal
		}
		if replay {
			r.PreviousAllocationFloor, r.Timestamp = 41, 42
			return true, nil
		}
		r.PreviousAllocationFloor, r.Timestamp = 42, 43
		applyV4ReservationEnd(t, state, 43)
		return true, nil
	})
	require.Equal(t, 2, calls)
	if replay {
		require.ErrorContains(t, err, "invalid timestamp reservation")
		require.Zero(t, floor)
		require.Equal(t, uint64(42), state.AllocationFloor())
		return
	}
	require.NoError(t, err)
	require.Equal(t, state.PhaseDFloor(), floor)
	require.Equal(t, uint64(43), state.AllocationFloor())
}

func checkV4LateApply(t *testing.T, phaseD bool, refusal error, interrupted int, duringLookup bool, before, end uint64) {
	t.Helper()
	// The TSO end can move from 42 to 43 even if the independently
	// sampled data floor is already 100. Detect any such movement.
	var dataFloor uint64
	if !phaseD {
		dataFloor = 100
	}
	state := newV4ReservationState(t, phaseD)
	applyV4ReservationEnd(t, state, before)
	applied := make(chan any, 1)
	calls := 0
	caller, leader := newV4ReservationPeers(t, phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls < interrupted {
			return true, raftadmission.ErrStale
		}
		if calls == interrupted {
			if errors.Is(refusal, context.DeadlineExceeded) {
				<-ctx.Done()
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
				refusal = ctx.Err()
			}
			delay := 50 * time.Millisecond
			if duringLookup {
				delay = 120 * time.Millisecond
			}
			time.AfterFunc(delay, func() {
				applied <- state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), end))
			})
			return true, refusal
		}
		// A later valid window must not mask an earlier lost allocation.
		r.PreviousAllocationFloor = max(dataFloor, end)
		r.Timestamp = r.PreviousAllocationFloor + 1
		applyV4ReservationEnd(t, state, r.Timestamp)
		return true, nil
	})
	leader.cutoverFloor = dataFloor
	if duringLookup {
		// The retry starts after 100ms. Its generation read can block on
		// the owner lock while the previous request takes effect.
		caller.sessionGeneration = func() uint64 {
			if calls == interrupted {
				time.Sleep(40 * time.Millisecond)
			}
			return 1
		}
	}
	floor, err := requestV4DedicatedTimestamp(t.Context(), caller, leader, phaseD)
	select {
	case result := <-applied:
		require.Nil(t, result)
	default:
		t.Fatal("allocation did not apply before the next dispatch")
	}
	require.ErrorIs(t, err, refusal)
	require.Zero(t, floor)
	require.Equal(t, interrupted, calls)
	require.Equal(t, end, state.AllocationFloor())
}

func v4DataShardAt(t *testing.T, at uint64) *kv.ShardGroup {
	t.Helper()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("value"), at, 0))
	return &kv.ShardGroup{Store: st}
}

func TestV4ReservationSamplesEveryDataGroup(t *testing.T) {
	// Any data replica can hold the largest pre-existing commit. Neither
	// the group-zero store nor the order of the peers determines the floor.
	const high = uint64(1<<55 + 3)
	for peer := range 3 {
		for _, group := range []uint64{1, 2} {
			t.Run(fmt.Sprintf("peer=%d/group=%d", peer, group), func(t *testing.T) {
				peers := make([]v4DedicatedTSOPeer, 3)
				for i := range peers {
					peers[i].shards = map[uint64]*kv.ShardGroup{
						0: v4DataShardAt(t, high+1), 1: v4DataShardAt(t, 72), 2: v4DataShardAt(t, 80),
					}
				}
				peers[peer].shards[group] = v4DataShardAt(t, high)
				owner := v4InitialCutoverOwner(t, peers)
				require.Equal(t, high, owner.cutoverFloor)
				for i := range peers {
					require.Zero(t, peers[i].cutoverFloor)
				}
			})
		}
	}
}

func v4CutoverTestPeers(t *testing.T, leader, caller v4DedicatedTSOPeer) []v4DedicatedTSOPeer {
	t.Helper()
	peers := []v4DedicatedTSOPeer{leader, caller, {}}
	for i := range peers {
		peers[i].shards = map[uint64]*kv.ShardGroup{
			0: v4DataShardAt(t, 130), 1: v4DataShardAt(t, 72), 2: v4DataShardAt(t, 80),
		}
	}
	peers[2].shards[2] = v4DataShardAt(t, 100)
	return peers
}

func TestV4ReservationRequiresCutoverEvidence(t *testing.T) {
	for peer := range 3 {
		for _, id := range []uint64{1, 2} {
			for _, missing := range []string{"data group", "store for group"} {
				t.Run(fmt.Sprintf("%s/peer=%d/group=%d", missing, peer, id), func(t *testing.T) {
					checkV4MissingCutoverEvidence(t, peer, id, missing, 42)
				})
			}
		}
	}
	t.Run("unsampled owner", func(t *testing.T) {
		checkV4MissingCutoverEvidence(t, 0, 0, "unsampled", 42)
	})
	// The largest data commit is 100. Both equality and a legacy
	// allocation above that value must stop the first reservation.
	for _, legacy := range []uint64{100, 101} {
		t.Run(fmt.Sprintf("seed=100/legacy=%d", legacy), func(t *testing.T) {
			checkV4MissingCutoverEvidence(t, 0, 0, "seed", legacy)
		})
	}
}

func checkV4MissingCutoverEvidence(t *testing.T, peer int, id uint64, missing string, legacy uint64) {
	t.Helper()
	state := kv.NewTSOStateMachine(kv.NewHLC())
	calls := 0
	caller, leader := newV4ReservationPeers(t, false, state, func(context.Context, *pb.GetTimestampResponse) (bool, error) {
		calls++
		return false, nil
	})
	peers := v4CutoverTestPeers(t, leader, caller)
	want := fmt.Sprintf("TSO peer %d missing %s %d", peer, missing, id)
	switch missing {
	case "data group":
		delete(peers[peer].shards, id)
	case "store for group":
		peers[peer].shards[id] = &kv.ShardGroup{}
	case "seed", "unsampled":
		want = "missing seeded data above legacy allocation"
	}
	applyV4ReservationEnd(t, state, legacy)
	failure := &v4ReservationFailure{TB: t}
	require.PanicsWithValue(t, failure, func() {
		if missing == "unsampled" {
			// Calling the original dispatch directly must not skip the data check.
			reserveV4DedicatedTimestamp(failure, t.Context(), peers[1], peers[0], false)
			return
		}
		reserveV4InitialCutover(failure, t.Context(), peers)
	})
	require.Zero(t, calls)
	require.Contains(t, failure.message, want)
}

type v4CutoverAttempt struct {
	name                     string
	refusal                  error
	ambiguous, markerApplied bool
	duringBackoff            uint64
}

// A definite refusal allows another caller to commit a window during the wait.
// Cover both a peer completing cutover and one finding the marker already active.
func (tc v4CutoverAttempt) refuse(t *testing.T, state *kv.TSOStateMachine) error {
	t.Helper()
	if tc.markerApplied {
		require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	}
	if tc.duringBackoff != 0 {
		time.AfterFunc(50*time.Millisecond, func() {
			if !tc.markerApplied {
				assert.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
			}
			assert.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), tc.duringBackoff)))
		})
	}
	return tc.refusal
}

// Model the durable state independently of a stale or replayed reply.
func (tc v4CutoverAttempt) issue(t *testing.T, state *kv.TSOStateMachine, previous, timestamp uint64) {
	t.Helper()
	require.Equal(t, tc.markerApplied || tc.duringBackoff != 0, state.CutoverActive())
	require.Equal(t, max(42, tc.duringBackoff), state.AllocationFloor())
	if !state.CutoverActive() {
		require.Nil(t, state.Apply([]byte("\x07TSOC\x01")))
	}
	if previous > max(100, tc.duringBackoff) {
		applyV4ReservationEnd(t, state, previous)
	}
	if timestamp > state.AllocationFloor() {
		applyV4ReservationEnd(t, state, timestamp)
	}
}

func TestV4ReservationCutoverDataFloor(t *testing.T) {
	lost := status.Error(codes.Canceled, "context canceled while waiting for connections to become ready")
	for _, tc := range []v4CutoverAttempt{
		{name: "initial"},
		{name: "refused", refusal: raftadmission.ErrStale},
		{name: "peer completes cutover", refusal: raftadmission.ErrStale, duringBackoff: 101},
		{name: "peer issues after marker", refusal: kv.ErrTSONotLeader, markerApplied: true, duringBackoff: 101},
		{name: "interrupted", refusal: lost, ambiguous: true},
		{name: "term change after marker", refusal: kv.ErrTSONotLeader, markerApplied: true},
		{name: "disconnect after marker", refusal: status.Error(codes.Unavailable, "lost cutover"), ambiguous: true, markerApplied: true},
	} {
		for _, w := range []struct{ previous, timestamp uint64 }{
			{42, 43}, {42, 101}, {99, 100}, {99, 101}, {100, 101}, {100, 102}, {101, 102},
		} {
			t.Run(fmt.Sprintf("%s/previous=%d/timestamp=%d", tc.name, w.previous, w.timestamp), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					checkV4CutoverDataFloor(t, tc, w.previous, w.timestamp)
				})
			})
		}
	}
}

func checkV4CutoverDataFloor(t *testing.T, tc v4CutoverAttempt, previous, timestamp uint64) {
	t.Helper()
	// The group-zero snapshot still holds 42, while the initial term
	// floor must include the data commit at 100.
	state := kv.NewTSOStateMachine(kv.NewHLC())
	applyV4ReservationEnd(t, state, 42)
	want := 1
	if tc.refusal != nil {
		want++
	}
	calls := 0
	caller, leader := newV4ReservationPeers(t, false, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		require.LessOrEqual(t, calls, want)
		if calls < want {
			// The term check can fail after commitCutover but before allocation.
			return true, tc.refuse(t, state)
		}
		tc.issue(t, state, previous, timestamp)
		r.PreviousAllocationFloor, r.Timestamp = previous, timestamp
		return true, nil
	})
	peers := v4CutoverTestPeers(t, leader, caller)
	stale := previous < max(100, tc.duringBackoff)
	if stale || (previous > 100 && tc.ambiguous) {
		failure := &v4ReservationFailure{TB: t}
		require.PanicsWithValue(t, failure, func() { reserveV4InitialCutover(failure, t.Context(), peers) })
		if stale {
			require.Contains(t, failure.message, "invalid timestamp reservation")
		} else {
			require.Contains(t, failure.message, tc.refusal.Error())
		}
	} else {
		reserveV4InitialCutover(t, t.Context(), peers)
	}
	require.Equal(t, want, calls)
	require.Equal(t, max(timestamp, tc.duringBackoff), state.AllocationFloor())
	require.Zero(t, peers[0].cutoverFloor)
}

type v4InterruptedWindow struct {
	name                     string
	failures                 []error
	previous, timestamp, end uint64
	ambiguous                bool
}

func TestV4ReservationChecksWindowAfterInterruption(t *testing.T) {
	lost := status.Error(codes.Unavailable, "lost reservation reply")
	refused := raftadmission.ErrStale
	for _, tc := range []v4InterruptedWindow{
		{"late first allocation", []error{lost}, 11, 12, 12, true},
		{"local cancellation", []error{context.Canceled}, 11, 12, 12, true},
		{"wire cancellation", []error{status.Error(codes.Canceled, "peer canceled")}, 11, 12, 12, true},
		{"local deadline", []error{context.DeadlineExceeded}, 11, 12, 12, true},
		{"wire deadline", []error{status.Error(codes.DeadlineExceeded, "peer timed out")}, 11, 12, 12, true},
		{"refusal after disconnect", []error{lost, refused}, 11, 12, 12, true},
		{"disconnect after refusal", []error{refused, lost}, 11, 12, 12, true},
		{"physical tick", []error{lost}, 1 << 16, 1<<16 + 1, 1<<16 + 1, true},
		{"definite refusal", []error{refused}, 11, 12, 12, false},
		{"committed retry", []error{lost}, 10, 11, 11, false},
		{"unapplied retry", []error{lost}, 10, 11, 10, false},
		{"unapplied after refusal", []error{lost, refused}, 10, 11, 10, false},
		{"past the applied retry end", []error{lost}, 10, 12, 11, false},
		{"later allocation", []error{lost}, 10, 11, 12, false},
		{"fresh physical tick", []error{lost}, 10, 1 << 16, 1 << 16, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			interrupted := tc.failures[0]
			if errors.Is(interrupted, raftadmission.ErrStale) && tc.ambiguous {
				interrupted = tc.failures[1]
			}
			for _, phaseD := range []bool{false, true} {
				if !phaseD && (errors.Is(interrupted, context.DeadlineExceeded) || status.Code(interrupted) == codes.DeadlineExceeded) {
					continue // Cutover cannot retry a timed-out request.
				}
				synctest.Test(t, func(t *testing.T) {
					tc.check(t, phaseD, interrupted)
				})
			}
		})
	}
}

func (tc v4InterruptedWindow) check(t *testing.T, phaseD bool, interrupted error) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	applyV4ReservationEnd(t, state, 10)
	calls := 0
	floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(ctx context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		require.Equal(t, uint64(10), state.AllocationFloor())
		if calls <= len(tc.failures) {
			if errors.Is(tc.failures[calls-1], context.DeadlineExceeded) {
				<-ctx.Done()
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
				return true, ctx.Err()
			}
			return true, tc.failures[calls-1]
		}
		// The retry is already in flight when the first allocation
		// applies. Only its reply can now reveal the intervening window.
		if tc.previous > 10 {
			applyV4ReservationEnd(t, state, tc.previous)
		}
		r.PreviousAllocationFloor, r.Timestamp = tc.previous, tc.timestamp
		// The durable end is independent of the claimed timestamp.
		if tc.end > tc.timestamp {
			applyV4ReservationEnd(t, state, tc.timestamp)
		}
		if tc.end > 10 {
			applyV4ReservationEnd(t, state, tc.end)
		}
		return true, nil
	})
	require.Equal(t, len(tc.failures)+1, calls)
	require.Equal(t, tc.end, state.AllocationFloor())
	if tc.timestamp > tc.end {
		require.ErrorContains(t, err, "invalid timestamp reservation")
		require.ErrorIs(t, err, interrupted)
		require.Zero(t, floor)
		return
	}
	if tc.ambiguous {
		require.ErrorIs(t, err, interrupted)
		require.Zero(t, floor)
		return
	}
	require.NoError(t, err)
	require.Equal(t, state.PhaseDFloor(), floor)
}

func TestV4ReservationRechecksMarkerBeforeRetry(t *testing.T) {
	// A failed release can leave a marker but no new allocation. Only a
	// retry against an already active marker may follow the physical clock.
	for _, markerCall := range []int{1, 2} {
		t.Run(fmt.Sprintf("markerCall=%d", markerCall), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				state := newV4ReservationState(t, false)
				applyV4ReservationEnd(t, state, 42)
				calls := 0
				floor, err := runV4ReservationWithState(t, t.Context(), true, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
					calls++
					if calls == markerCall {
						require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 50)))
					}
					if calls == 1 {
						return true, kv.ErrTSONotLeader
					}
					r.PhaseDFloor, r.PreviousAllocationFloor, r.Timestamp = 50, 50, 1<<kv.HLCLogicalBits
					applyV4ReservationEnd(t, state, r.Timestamp)
					return true, nil
				})
				require.Equal(t, 2, calls)
				if markerCall == 2 {
					require.ErrorContains(t, err, "invalid timestamp reservation")
					require.Zero(t, floor)
					return
				}
				require.NoError(t, err)
				require.Equal(t, uint64(50), floor)
			})
		})
	}
}

func TestV4ReservationChecksFirstMarkerAfterInterruption(t *testing.T) {
	lost := status.Error(codes.Unavailable, "lost first activation")
	pending := status.Error(codes.ResourceExhausted, kv.ErrTSOPhaseDActivationPending.Error())
	for _, tc := range []struct {
		failures            []error
		previous, timestamp uint64
		invalid             bool
	}{
		{[]error{lost}, 50, 51, false}, // the second call completes activation
		{[]error{lost}, 50, 52, false}, // the first marker applies just before the allocator runs
		{[]error{lost}, 51, 52, false}, // the first window also committed
		// An intervening refusal cannot settle an earlier disconnect.
		{[]error{lost, raftadmission.ErrStale}, 50, 52, false},
		{[]error{lost, raftadmission.ErrStale}, 51, 52, false},
		{[]error{pending, lost, raftadmission.ErrStale}, 50, 52, false},
		{[]error{pending, lost, raftadmission.ErrStale}, 51, 52, false},
		// A pending seal alone cannot enable the active clock.
		{[]error{pending}, 50, 51, false},
		{[]error{pending}, 50, 52, true},
		{[]error{pending}, 51, 52, true},
		{[]error{pending, raftadmission.ErrStale}, 50, 51, false},
		{[]error{pending, raftadmission.ErrStale}, 50, 52, true},
	} {
		synctest.Test(t, func(t *testing.T) {
			state := newV4ReservationState(t, false)
			applyV4ReservationEnd(t, state, 42)
			calls := 0
			floor, err := runV4ReservationWithState(t, t.Context(), true, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
				calls++
				if calls == 1 {
					require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), 50)))
				}
				require.False(t, state.PhaseDActive())
				require.Equal(t, uint64(50), state.PendingPhaseDFloor())
				if calls <= len(tc.failures) {
					return true, tc.failures[calls-1]
				}
				require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 50)))
				if tc.previous > 50 {
					applyV4ReservationEnd(t, state, tc.previous)
				}
				r.PhaseDFloor, r.PreviousAllocationFloor, r.Timestamp = 50, tc.previous, tc.timestamp
				applyV4ReservationEnd(t, state, r.Timestamp)
				return true, nil
			})
			require.Equal(t, len(tc.failures)+1, calls)
			if tc.invalid {
				require.ErrorContains(t, err, "invalid timestamp reservation")
				require.Zero(t, floor)
				return
			}
			if tc.previous > 50 {
				require.ErrorIs(t, err, lost)
				require.Zero(t, floor)
				return
			}
			require.NoError(t, err)
			require.Equal(t, uint64(50), floor)
		})
	}
}

func v4ReservationParent(t *testing.T, until time.Duration, explicit bool) (context.Context, context.CancelFunc) {
	t.Helper()
	if !explicit {
		return context.WithTimeout(t.Context(), until)
	}
	ctx, cancel := context.WithCancel(t.Context())
	timer := time.AfterFunc(until, cancel)
	return ctx, func() {
		timer.Stop()
		cancel()
	}
}

type v4ReservationExit struct {
	name       string
	expire     time.Duration
	cancel     bool
	generation uint64
	refused    error
}

func TestV4ReservationTracksInterruptedCallUntilExit(t *testing.T) {
	for _, tc := range []v4ReservationExit{
		{"expired in backoff", 175 * time.Millisecond, false, 0, raftadmission.ErrStale},
		{"canceled in backoff", 175 * time.Millisecond, true, 0, raftadmission.ErrStale},
		{"expired in generation lookup", 225 * time.Millisecond, false, 1, raftadmission.ErrStale},
		{"canceled in generation lookup", 225 * time.Millisecond, true, 1, raftadmission.ErrStale},
		{"expired checking stable denial", 175 * time.Millisecond, false, 1, peersession.ErrDenied},
		{"canceled checking stable denial", 175 * time.Millisecond, true, 1, peersession.ErrDenied},
		{"expired checking rotated session", 175 * time.Millisecond, false, 2, peersession.ErrDenied},
		{"canceled checking rotated session", 175 * time.Millisecond, true, 2, peersession.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					tc.check(t, phaseD)
				})
			}
		})
	}
}

func (tc v4ReservationExit) check(t *testing.T, phaseD bool) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	applyV4ReservationEnd(t, state, 10)
	lost := status.Error(codes.Unavailable, "reservation disconnected")
	parent, cancel := v4ReservationParent(t, tc.expire, tc.cancel)
	defer cancel()
	expected := context.DeadlineExceeded
	if tc.cancel {
		expected = context.Canceled
	}
	start := time.Now()
	calls := 0
	applied := make(chan any, 1)
	caller, leader := newV4ReservationPeers(t, phaseD, state, func(context.Context, *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls == 1 {
			return true, lost
		}
		time.AfterFunc(50*time.Millisecond, func() {
			applied <- state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), 11))
		})
		return true, tc.refused
	})
	if tc.generation != 0 {
		caller.sessionGeneration = func() uint64 {
			if calls == 2 {
				<-parent.Done()
				return tc.generation
			}
			return 1
		}
	}
	floor, err := requestV4DedicatedTimestamp(parent, caller, leader, phaseD)
	require.Equal(t, tc.expire, time.Since(start))
	require.Equal(t, 2, calls)
	require.Zero(t, floor)
	require.Equal(t, uint64(11), state.AllocationFloor())
	require.Nil(t, <-applied)
	require.ErrorIs(t, err, expected)
	require.ErrorIs(t, err, tc.refused)
	require.ErrorIs(t, err, lost)
}

func TestV4ReservationParentEndsDuringLaterAttempt(t *testing.T) {
	lost := status.Error(codes.Unavailable, "initial disconnect")
	stale, closed := raftadmission.ErrStale, raftadmission.ErrClosed
	second := status.Error(codes.Unavailable, "another disconnect")
	for _, tc := range []struct {
		name     string
		attempts []error
		want     []error
	}{
		{"retry after refusal", []error{lost, stale}, []error{lost, stale}},
		{"retry after another disconnect", []error{lost, stale, second}, []error{lost, stale, second}},
		{"latest refusal is closed", []error{lost, stale, closed, second}, []error{lost, closed, second}},
		{"latest refusal is stale", []error{lost, closed, second, stale}, []error{lost, stale}},
		{"refused before disconnect", []error{closed, lost, stale, second}, []error{lost, stale, second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				for _, explicit := range []bool{false, true} {
					synctest.Test(t, func(t *testing.T) {
						checkV4LaterAttemptExit(t, phaseD, explicit, tc.attempts, tc.want)
					})
				}
			}
		})
	}
}

func checkV4LaterAttemptExit(t *testing.T, phaseD, explicit bool, attempts, causes []error) {
	t.Helper()
	start := time.Now()
	until := time.Duration(len(attempts))*100*time.Millisecond + 25*time.Millisecond
	parent, cancel := v4ReservationParent(t, until, explicit)
	defer cancel()
	want := context.DeadlineExceeded
	if explicit {
		want = context.Canceled
	}
	calls := 0
	floor, err := runV4ReservationWithState(t, parent, phaseD, newV4ReservationState(t, phaseD),
		func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
			calls++
			if calls <= len(attempts) {
				return true, attempts[calls-1]
			}
			<-ctx.Done()
			return true, ctx.Err()
		})
	require.Equal(t, until, time.Since(start))
	require.Equal(t, len(attempts)+1, calls)
	require.Zero(t, floor)
	require.ErrorIs(t, err, want)
	for _, cause := range causes {
		require.ErrorIs(t, err, cause)
	}
}

func TestV4ReservationInterruptedAcrossRefusals(t *testing.T) {
	lost := status.Error(codes.Unavailable, "transport is closing")
	refused := raftadmission.ErrStale
	for _, tc := range []struct {
		name         string
		failures     []error
		advanceAfter int
		stop         bool
	}{
		{"apply after refusal", []error{lost, refused}, 2, true},
		{"apply after two refusals", []error{lost, refused, kv.ErrTSONotLeader}, 3, true},
		{"apply after two disconnects", []error{lost, context.Canceled}, 2, true},
		{"apply before disconnect", []error{refused, lost}, 1, false},
		{"apply before disconnect then refuse", []error{refused, lost, refused}, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, phaseD := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					checkV4InterruptedRetries(t, phaseD, tc.failures, tc.advanceAfter, tc.stop)
				})
			}
		})
	}
}

func checkV4InterruptedRetries(t *testing.T, phaseD bool, failures []error, advanceAfter int, stop bool) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	applyV4ReservationEnd(t, state, 10)
	applied := make(chan any, 1)
	calls := 0
	floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls == advanceAfter {
			// Commit halfway through the selected backoff. Only a disconnect
			// that predates this allocation makes its outcome ambiguous.
			time.AfterFunc(50*time.Millisecond, func() {
				applied <- state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), 11))
			})
		}
		if calls <= len(failures) {
			return true, failures[calls-1]
		}
		r.PreviousAllocationFloor, r.Timestamp = 11, 12
		applyV4ReservationEnd(t, state, 12)
		return true, nil
	})
	select {
	case result := <-applied:
		require.Nil(t, result)
	default:
		t.Fatal("allocation did not apply between attempts")
	}
	if stop {
		require.ErrorIs(t, err, failures[0])
		require.ErrorIs(t, err, failures[len(failures)-1])
		require.Zero(t, floor)
		require.Equal(t, len(failures), calls)
		require.Equal(t, uint64(11), state.AllocationFloor())
		return
	}
	require.NoError(t, err)
	require.Equal(t, len(failures)+1, calls)
	require.Equal(t, state.PhaseDFloor(), floor)
	require.Equal(t, uint64(12), state.AllocationFloor())
}

func TestV4ReservationPendingAttemptDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		window, cancel := context.WithTimeout(t.Context(), 46300*time.Millisecond)
		defer cancel()
		attempt := v4PendingDeadline{Context: window, at: time.Now().Add(15 * time.Second)}
		state := newV4ReservationState(t, true)
		calls := 0
		caller, leader := newV4ReservationPeers(t, true, state, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
			calls++
			applyV4ReservationEnd(t, state, 10)
			time.Sleep(time.Until(attempt.at))
			require.NoError(t, ctx.Err())
			return true, nil
		})
		response, rpcErr, terminal := callV4DedicatedTimestamp(window, attempt, caller, leader, true)
		require.ErrorIs(t, terminal, context.DeadlineExceeded)
		require.Nil(t, response)
		require.NoError(t, rpcErr)
		require.NoError(t, window.Err())
		require.Equal(t, 1, calls)
	})
}

func TestV4ReservationRefreshesAppliedWindow(t *testing.T) {
	const proposal = "reserve dedicated TSO window: tso commit allocation floor: kv: dynamic wrapped propose: "
	native := proposal + raftengine.ErrNativeAdmissionDenied.Error() + ": "
	both := []bool{false, true}
	for _, tc := range []struct {
		name    string
		refusal error
		phases  []bool
	}{
		{"stale admission", raftadmission.ErrStale, both},
		{"closed admission", raftadmission.ErrClosed, both},
		{"binding refused before enqueue", status.Error(codes.Unavailable, proposal+raftadmission.ErrStale.Error()), both},
		{"native refusal before append", status.Error(codes.Canceled, native+context.Canceled.Error()), both},
		// Ordinary cutover stops on a timeout. Only Phase D can retry.
		{"native timeout before append", status.Error(codes.DeadlineExceeded, native+context.DeadlineExceeded.Error()), []bool{true}},
		{"transfer before append", status.Error(codes.Unavailable, proposal+"etcd raft leadership transfer is in progress"), both},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, wire := range v4ReservationRefusalForms(tc.refusal) {
				// During the failed call an advance is ambiguous, even
				// for a local refusal. A later advance during backoff
				// after a definite refusal is an independent window.
				checkV4LostProposal(t, wire)
				for _, phaseD := range tc.phases {
					for _, fresh := range []bool{false, true} {
						synctest.Test(t, func(t *testing.T) {
							checkV4ReservationAfterRefusal(t, wire, phaseD, fresh)
						})
					}
				}
			}
		})
	}
}

func checkV4ReservationAfterRefusal(t *testing.T, refusal error, phaseD, fresh bool) {
	t.Helper()
	state := newV4ReservationState(t, phaseD)
	applyV4ReservationEnd(t, state, 10)
	applied := make(chan any, 1)
	calls := 0
	floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
		calls++
		if calls == 1 {
			// An unrelated reservation commits halfway through the retry delay.
			time.AfterFunc(50*time.Millisecond, func() {
				applied <- state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), 11))
			})
			return true, refusal
		}
		select {
		case result := <-applied:
			require.Nil(t, result)
		default:
			t.Fatal("retry did not wait for the intervening allocation")
		}
		require.Equal(t, uint64(11), state.AllocationFloor())
		r.PreviousAllocationFloor, r.Timestamp = 10, 11
		if fresh {
			r.PreviousAllocationFloor, r.Timestamp = 11, 12
			applyV4ReservationEnd(t, state, 12)
		}
		return true, nil
	})
	require.Equal(t, 2, calls)
	if fresh {
		require.NoError(t, err)
		require.Equal(t, state.PhaseDFloor(), floor)
		require.Equal(t, uint64(12), state.AllocationFloor())
		return
	}
	require.ErrorContains(t, err, "invalid timestamp reservation")
	require.Zero(t, floor)
}

func TestV4ReservationRejectsZeroPhaseDMarker(t *testing.T) {
	for _, phaseD := range []bool{false, true} {
		state := newV4ReservationState(t, false)
		require.Nil(t, state.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 0)))
		require.True(t, state.PhaseDActive())
		require.Zero(t, state.PhaseDFloor())
		calls := 0
		floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
			calls++
			r.PhaseDFloor, r.PreviousAllocationFloor = 0, 0
			applyV4ReservationEnd(t, state, 10)
			return true, nil
		})
		require.Equal(t, 1, calls)
		require.ErrorContains(t, err, "invalid timestamp reservation")
		require.Zero(t, floor)
	}
}

func TestV4ReservationChecksAppliedMode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		requestD bool
		state    *kv.TSOStateMachine
	}{
		{"cutover not applied", false, kv.NewTSOStateMachine(kv.NewHLC())},
		{"phase D not applied", true, newV4ReservationState(t, false)},
		{"unexpected phase D", false, newV4ReservationState(t, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			floor, err := runV4ReservationWithState(t, t.Context(), tc.requestD, tc.state, func(_ context.Context, _ *pb.GetTimestampResponse) (bool, error) {
				calls++
				applyV4ReservationEnd(t, tc.state, 10)
				return true, nil
			})
			require.Equal(t, 1, calls)
			require.ErrorContains(t, err, "invalid timestamp reservation")
			require.Zero(t, floor)
		})
	}
}

func TestV4ReservationStopsOnInvalidReply(t *testing.T) {
	for _, tc := range []struct {
		name       string
		phaseD     bool
		invalidate func(*pb.GetTimestampResponse)
	}{
		{"wire version", true, func(r *pb.GetTimestampResponse) { r.ReservationProtocolVersion = kv.TSOPhysicalBandProtocolVersion }},
		{"wire version cutover", false, func(r *pb.GetTimestampResponse) { r.ReservationProtocolVersion = kv.TSOPhysicalBandProtocolVersion }},
		{"unknown version", true, func(r *pb.GetTimestampResponse) { r.ReservationProtocolVersion = 2 }},
		{"band end cutover", false, func(r *pb.GetTimestampResponse) { r.CommittedBandEnd = 11 }},
		{"issued cursor cutover", false, func(r *pb.GetTimestampResponse) { r.PreviousIssuedCursor = 8 }},
		{"unknown version cutover", false, func(r *pb.GetTimestampResponse) { r.ReservationProtocolVersion = 2 }},
		{"band end", true, func(r *pb.GetTimestampResponse) { r.CommittedBandEnd = 11 }},
		{"issued cursor", true, func(r *pb.GetTimestampResponse) { r.PreviousIssuedCursor = 8 }},
		{"previous below phase D", true, func(r *pb.GetTimestampResponse) { r.PreviousAllocationFloor = r.PhaseDFloor - 1 }},
		{"equal to floor", true, func(r *pb.GetTimestampResponse) { r.Timestamp = r.PhaseDFloor }},
		{"below floor", true, func(r *pb.GetTimestampResponse) { r.Timestamp = r.PhaseDFloor - 1 }},
		{"different applied floor", true, func(r *pb.GetTimestampResponse) { r.PhaseDFloor-- }},
		{"missing floor", true, func(r *pb.GetTimestampResponse) { r.PhaseDFloor = 0 }},
		{"inactive floor", false, func(r *pb.GetTimestampResponse) { r.PhaseDFloor, r.PreviousAllocationFloor = 1, 1 }},
		{"missing count", true, func(r *pb.GetTimestampResponse) { r.Count = 0 }},
		{"zero timestamp", false, func(r *pb.GetTimestampResponse) { r.Timestamp = 0 }},
		{"wrong count", true, func(r *pb.GetTimestampResponse) { r.Count++ }},
		{"uncommitted", true, func(r *pb.GetTimestampResponse) { r.CommittedByDedicatedTso = false }},
		{"cutover missing", true, func(r *pb.GetTimestampResponse) { r.CutoverActive = false }},
		{"cutover not activated", false, func(r *pb.GetTimestampResponse) { r.CutoverActive = false }},
		{"cutover missing count", false, func(r *pb.GetTimestampResponse) { r.Count = 0 }},
		{"cutover wrong count", false, func(r *pb.GetTimestampResponse) { r.Count++ }},
		{"cutover uncommitted", false, func(r *pb.GetTimestampResponse) { r.CommittedByDedicatedTso = false }},
		{"cutover at previous allocation", false, func(r *pb.GetTimestampResponse) { r.PreviousAllocationFloor = r.Timestamp }},
		{"cutover below previous allocation", false, func(r *pb.GetTimestampResponse) { r.PreviousAllocationFloor = r.Timestamp + 1 }},
		{"phase D at previous allocation", true, func(r *pb.GetTimestampResponse) { r.PreviousAllocationFloor = r.Timestamp }},
		{"phase D below previous allocation", true, func(r *pb.GetTimestampResponse) { r.PreviousAllocationFloor = r.Timestamp + 1 }},
		{"phase missing", true, func(r *pb.GetTimestampResponse) { r.PhaseDActive = false }},
		{"premature activation", false, func(r *pb.GetTimestampResponse) { r.PhaseDActive = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, initial := range []bool{false, true} {
				t.Run(fmt.Sprintf("initial=%t", initial), func(t *testing.T) {
					checkV4InvalidReply(t, tc.phaseD, initial, tc.invalidate)
				})
			}
		})
	}
}

func checkV4InvalidReply(t *testing.T, phaseD, initial bool, invalidate func(*pb.GetTimestampResponse)) {
	t.Helper()
	for _, refusal := range []error{nil, raftadmission.ErrStale, status.Error(codes.Unavailable, "lost reply")} {
		synctest.Test(t, func(t *testing.T) {
			state := newV4ReservationState(t, phaseD && !initial)
			if initial && !phaseD {
				state = kv.NewTSOStateMachine(kv.NewHLC())
			}
			firstReply := 1
			if refusal != nil {
				firstReply++
			}
			calls := 0
			start := time.Now()
			floor, err := runV4ReservationWithState(t, t.Context(), phaseD, state, func(_ context.Context, r *pb.GetTimestampResponse) (bool, error) {
				calls++
				if calls < firstReply {
					return true, refusal
				}
				if initial {
					marker := []byte("\x07TSOC\x01")
					if phaseD {
						marker = binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 9)
					}
					require.Nil(t, state.Apply(marker))
				}
				applyV4ReservationEnd(t, state, 11)
				if calls == firstReply {
					invalidate(r)
				}
				return true, nil
			})
			require.ErrorContains(t, err, "invalid timestamp reservation")
			require.Zero(t, floor)
			require.Equal(t, firstReply, calls)
			require.Equal(t, time.Duration(firstReply-1)*100*time.Millisecond, time.Since(start))
		})
	}
}

func TestV4ReservationStopsWhenCallerEnds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handled bool
		cancel  bool
		err     error
	}{
		{"canceled during timeout", true, true, status.Error(codes.DeadlineExceeded, "prepare timeout")},
		{"late success", true, true, nil},
		{"unhandled without error", false, false, nil},
		{"unhandled", false, false, status.Error(codes.Unavailable, "no route")},
		{"terminal", true, false, status.Error(codes.Internal, "invalid window")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			floor, err := runV4ReservationProbe(t, parent, true, func(context.Context, *pb.GetTimestampResponse) (bool, error) {
				calls++
				if tc.cancel {
					cancel()
				}
				if calls == 1 {
					return tc.handled, tc.err
				}
				return true, nil
			})
			switch {
			case tc.cancel:
				require.ErrorIs(t, err, context.Canceled)
				if tc.err != nil {
					require.ErrorIs(t, err, tc.err)
				}
			case !tc.handled:
				require.ErrorContains(t, err, "not handled")
			default:
				require.ErrorIs(t, err, tc.err)
			}
			require.Zero(t, floor)
			require.Equal(t, 1, calls)
		})
	}
}

func TestV4ReservationClampsFinalAttempt(t *testing.T) {
	for _, tc := range []struct {
		name          string
		parent, total time.Duration
		remaining     []time.Duration
	}{
		{"cut short by parent", 30 * time.Second, 30 * time.Second, []time.Duration{15 * time.Second, 14900 * time.Millisecond}},
		{"full phase D window", time.Minute, 46300 * time.Millisecond, []time.Duration{15 * time.Second, 15 * time.Second, 15 * time.Second, time.Second}},
	} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/active=%t", tc.name, active), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					parent, cancel := context.WithTimeout(t.Context(), tc.parent)
					defer cancel()
					start := time.Now()
					var calls int
					state := newV4TimingState(t, true, active)
					floor, err := runV4ReservationWithState(t, parent, true, state, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
						require.Equal(t, active, state.PhaseDActive())
						require.Less(t, calls, len(tc.remaining))
						deadline, ok := ctx.Deadline()
						require.True(t, ok)
						require.Equal(t, tc.remaining[calls], time.Until(deadline))
						calls++
						<-ctx.Done()
						return true, ctx.Err()
					})
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Zero(t, floor)
					require.Equal(t, tc.total, time.Since(start))
					require.Equal(t, len(tc.remaining), calls)
				})
			})
		}
	}
}

func TestV4DedicatedReservationBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stalls int
	}{
		{"slow success", 0},
		{"stall then slow success", 1},
		{"two stalls then slow success", 2},
	} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/active=%t", tc.name, active), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					state := newV4TimingState(t, true, active)
					var budgets []time.Duration
					caller, owner := newV4ReservationPeers(t, true, state, func(ctx context.Context, _ *pb.GetTimestampResponse) (bool, error) {
						deadline, ok := ctx.Deadline()
						require.True(t, ok)
						require.Equal(t, active, state.PhaseDActive())
						budgets = append(budgets, time.Until(deadline))
						if len(budgets) <= tc.stalls {
							<-ctx.Done()
							return true, ctx.Err()
						}
						// Exercise the tail of the final budget, including backoff.
						delay := 11 * time.Second
						if tc.stalls == 2 {
							delay = enablementE2EWait - 500*time.Millisecond
						}
						time.Sleep(delay)
						require.NoError(t, ctx.Err())
						issueV4TimedReservation(t, state, true)
						return true, nil
					})
					start := time.Now()
					require.Equal(t, uint64(9), reserveV4DedicatedTimestamp(t, t.Context(), caller, owner, true))
					require.Len(t, budgets, tc.stalls+1)
					for _, budget := range budgets {
						require.Equal(t, 15*time.Second, budget)
					}
					require.Less(t, time.Since(start), time.Duration(tc.stalls+1)*enablementE2EWait)
				})
			})
		}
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
