package server

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	v4CheckLeader     = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_CHECK_LEADER
	v4HoldHistory     = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_HOLD_HISTORY
	v4PrepareSource   = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_PREPARE_SOURCE
	v4PrepareTarget   = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_PREPARE_TARGET
	v4ExportPage      = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_EXPORT_PAGE
	v4ReadExport      = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_READ_EXPORTED_PAGE
	v4ReadSeals       = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_READ_TARGET_SEALS
	v4ReadSourceSeals = pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_READ_SOURCE_SEALS
)

type protectedV4Participants struct {
	pb.UnimplementedMigrationV4PeerServer
	root           *clusterbootstrap.GroupRuntime
	catalog        *distribution.CatalogStore
	runtimes       []*clusterbootstrap.GroupRuntime
	token          string
	preferredPeers sync.Map // participant group ID to last successful catalog peer address
	newReservation atomic.Bool
}

type protectedV4History struct {
	Hold      store.MVCCHistoryHold
	Watermark uint64
}

type protectedV4SourcePlan struct {
	Source   kv.V4SourcePreparation
	Brackets []kv.V4TargetBracket
	Terminal store.V4ControlCapacity
}

func (p *protectedV4Participants) RunParticipantStep(ctx context.Context, req *pb.MigrationV4ParticipantStepRequest) (
	*pb.MigrationV4ParticipantStepResponse, error,
) {
	receipt := peersession.CapturedReceipt(ctx)
	if receipt == nil || receipt.Message().Traffic != peersession.Control || receipt.Message().Group != p.root.Spec.ID ||
		receipt.Check(ctx) != nil {
		return nil, v4ParticipantRPCError(codes.PermissionDenied, peersession.ErrDenied)
	}
	reply, err := p.runLocalStep(ctx, req, receipt.Message().From)
	if err != nil {
		return nil, err
	}
	if err := receipt.Check(ctx); err != nil {
		return nil, v4ParticipantRPCError(codes.Unavailable, err)
	}
	return reply, nil
}

func (p *protectedV4Participants) runLocalStep(ctx context.Context, req *pb.MigrationV4ParticipantStepRequest, caller uint64) (
	*pb.MigrationV4ParticipantStepResponse, error,
) {
	digest, err := clusterbootstrap.MigrationV4StepDigest(req)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.InvalidArgument, err)
	}
	rt := clusterbootstrap.FindDefaultGroupRuntime(p.runtimes, req.GetParticipantGroupId())
	participant, meta, err := localV4Participant(rt, p.token)
	if err != nil || participant == nil {
		return nil, v4ParticipantRPCError(codes.Unavailable, errors.Join(raftengine.ErrNotLeader, err))
	}
	cut, err := p.readStepReservation(ctx, req, caller)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	applied, err := runV4ParticipantStep(ctx, rt, participant, meta, cut, req)
	return v4ParticipantStepReply(digest, applied, err)
}

func v4ParticipantStepReply(digest [32]byte, applied any, err error) (*pb.MigrationV4ParticipantStepResponse, error) {
	reply := &pb.MigrationV4ParticipantStepResponse{RequestDigest: digest[:]}
	switch {
	case errors.Is(err, store.ErrInvalidExportBudget):
		reply.Rejection = pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_CAPACITY
	case errors.Is(err, kv.ErrV4TargetWatermarkExceeded):
		reply.Rejection = pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_WATERMARK_EXCEEDED
	case err == nil:
		raw, err := json.Marshal(applied)
		if err != nil {
			return nil, v4ParticipantRPCError(codes.Internal, err)
		}
		reply.Applied = raw
	case status.Code(err) == codes.Unavailable, errors.IsAny(err, raftengine.ErrNotLeader, raftengine.ErrStaleAdmissionTerm, kv.ErrTransactionOutcomeUnknown):
		return nil, v4ParticipantRPCError(codes.Unavailable, err)
	default:
		return nil, v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	return reply, nil
}

func localV4Participant(rt *clusterbootstrap.GroupRuntime, token string) (*adapter.Internal, store.RaftControlMetadataStore, error) {
	if rt == nil || rt.BootstrapDomain == nil || !rt.PublicReady() {
		return nil, nil, nil
	}
	return localV4Leader(rt, protectedHistoryInternalOptions(rt, token)...)
}

func (p *protectedV4Participants) readStepReservation(ctx context.Context, req *pb.MigrationV4ParticipantStepRequest, caller uint64) (
	distribution.MigrationCut, error,
) {
	var cut distribution.MigrationCut
	owned, finish, ts, err := beginProtectedV4RecoveryRead(ctx, p.root)
	if err != nil {
		return cut, err
	}
	if req.GetStep() != v4ReadExport && !p.currentCatalogLeader(caller) {
		return cut, finish(raftengine.ErrNotLeader)
	}
	if req.GetStep() != v4CheckLeader {
		cut, err = p.verifyStepReservation(owned, ts, req)
	}
	return cut, finish(err)
}

func (p *protectedV4Participants) currentCatalogLeader(caller uint64) bool {
	engine := p.root.SnapshotEngine()
	if engine == nil || p.root.BootstrapPeerConfig == nil {
		return false
	}
	if caller == 0 {
		return engine.State() == raftengine.StateLeader
	}
	address := engine.Leader().Address
	for _, provision := range p.root.BootstrapPeerConfig.Provisions {
		if provision.Node.Member == caller && address != "" && provision.Node.Address == address {
			return true
		}
	}
	return false
}

func (p *protectedV4Participants) verifyStepReservation(ctx context.Context, ts uint64, req *pb.MigrationV4ParticipantStepRequest) (
	distribution.MigrationCut, error,
) {
	cut, committed, err := p.catalog.RecoverMigrationAt(ctx, req.GetJobId(), ts)
	if err != nil || committed != nil {
		return distribution.MigrationCut{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	digest, err := cut.ReservationDigest()
	if err != nil || !bytes.Equal(digest[:], req.GetReservationDigest()) {
		return distribution.MigrationCut{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	if !v4StepMatchesParticipant(req.GetStep(), req.GetParticipantGroupId(), cut) {
		return distribution.MigrationCut{}, distribution.ErrMigrationDecision
	}
	return cut, nil
}

func v4StepMatchesParticipant(step pb.MigrationV4ParticipantStep, group uint64, cut distribution.MigrationCut) bool {
	switch step {
	case v4PrepareSource, v4ExportPage, v4ReadExport, v4ReadSourceSeals:
		return group == cut.Source.GroupID
	case v4PrepareTarget, v4ReadSeals:
		return group == cut.TargetGroup
	case v4HoldHistory:
		return group == cut.Source.GroupID || group == cut.TargetGroup
	case pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_UNSPECIFIED, v4CheckLeader:
		return false
	default:
		return false
	}
}

type protectedV4ExportPosition struct {
	Watermark, Bracket, Sequence uint64
}

type protectedV4Export struct {
	Opening    []byte
	Checkpoint kv.V4SourceExportCheckpoint
}

func runV4ParticipantStep(ctx context.Context, rt *clusterbootstrap.GroupRuntime, participant *adapter.Internal,
	meta store.RaftControlMetadataStore, cut distribution.MigrationCut, req *pb.MigrationV4ParticipantStepRequest,
) (any, error) {
	switch req.GetStep() {
	case v4CheckLeader:
		// Discovery checks readiness only. Each later step enters its own
		// native Maintenance lane and obtains an applied barrier.
		_, _, err := store.ReadRoutePolicy(ctx, meta)
		return nil, errors.WithStack(err)
	case v4HoldHistory:
		return holdV4ParticipantHistory(ctx, rt, participant, cut, req.GetParameters())
	case v4PrepareSource:
		return prepareV4SourceStep(ctx, rt, participant, meta, cut, req.GetParameters())
	case v4PrepareTarget:
		return prepareV4TargetStep(ctx, rt, participant, cut, req.GetParameters())
	case v4ExportPage, v4ReadExport:
		return runV4ExportStep(ctx, rt, participant, meta, cut, req)
	case v4ReadSeals:
		return readV4TargetSeals(ctx, rt, meta, cut, req.GetParameters())
	case v4ReadSourceSeals:
		return readV4SourceSeals(ctx, rt, meta, cut, req.GetParameters())
	case pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_UNSPECIFIED:
		return nil, kv.ErrInvalidRequest
	default:
		return nil, kv.ErrInvalidRequest
	}
}

func holdV4ParticipantHistory(ctx context.Context, rt *clusterbootstrap.GroupRuntime, participant *adapter.Internal,
	cut distribution.MigrationCut, raw []byte,
) (protectedV4History, error) {
	if len(raw) != 0 {
		return protectedV4History{}, kv.ErrInvalidRequest
	}
	hold, err := participant.PrepareV4MigrationHistory(ctx, cut, max(1, rt.Store.LastCommitTS()), rt.BootstrapDomain.OperationAdmission)
	if err != nil {
		return protectedV4History{}, errors.WithStack(err)
	}
	state := protectedV4History{Hold: hold}
	err = readV4Participant(ctx, rt, func(context.Context) error {
		state.Watermark = max(1, rt.Store.LastCommitTS())
		return nil
	})
	return state, err
}

func prepareV4TargetStep(ctx context.Context, rt *clusterbootstrap.GroupRuntime, participant *adapter.Internal,
	cut distribution.MigrationCut, raw []byte,
) (kv.V4TargetPreparation, error) {
	var plan protectedV4SourcePlan
	if err := decodeV4Step(raw, &plan); err != nil {
		return kv.V4TargetPreparation{}, err
	}
	receipt, err := participant.PrepareV4MigrationTarget(ctx, kv.V4TargetPrepareCommand{
		Cut: cut, Source: plan.Source, Brackets: plan.Brackets, Terminal: plan.Terminal,
	}, rt.BootstrapDomain.OperationAdmission)
	return receipt, errors.WithStack(err)
}

func runV4ExportStep(ctx context.Context, rt *clusterbootstrap.GroupRuntime, participant *adapter.Internal,
	meta store.RaftControlMetadataStore, cut distribution.MigrationCut, req *pb.MigrationV4ParticipantStepRequest,
) (any, error) {
	var position protectedV4ExportPosition
	if err := decodeV4Step(req.GetParameters(), &position); err != nil {
		return nil, err
	}
	if req.GetStep() == v4ReadExport {
		return readV4Export(ctx, rt, meta, cut, position)
	}
	checkpoint, err := participant.CommitV4SourceExportCheckpoint(ctx, cut, position.Watermark,
		position.Bracket, position.Sequence, rt.BootstrapDomain.OperationAdmission)
	return checkpoint.Seal, errors.WithStack(err)
}

func readV4Participant(ctx context.Context, rt *clusterbootstrap.GroupRuntime, read func(context.Context) error) error {
	engine := rt.SnapshotEngine()
	if engine == nil {
		return raftengine.ErrNotLeader
	}
	owned, finish, err := rt.BootstrapDomain.OperationAdmission(ctx, rt.Spec.ID, kv.AdmissionMaintenance)
	if err != nil {
		return errors.WithStack(err)
	}
	term, err := v4CatalogReadTerm(owned, engine)
	if err == nil {
		err = read(owned)
	}
	if rt.SnapshotEngine() != engine || engine.Status().Term != term || engine.State() != raftengine.StateLeader {
		err = errors.Join(err, raftengine.ErrStaleAdmissionTerm)
	}
	return errors.WithStack(finish(err))
}

func prepareV4SourceStep(ctx context.Context, rt *clusterbootstrap.GroupRuntime, participant *adapter.Internal,
	meta store.RaftControlMetadataStore, cut distribution.MigrationCut, raw []byte,
) (protectedV4SourcePlan, error) {
	var result protectedV4SourcePlan
	var target protectedV4History
	if err := decodeV4Step(raw, &target); err != nil {
		return result, err
	}
	err := readV4Participant(ctx, rt, func(read context.Context) error {
		source, err := kv.ReadV4SourcePreparation(read, meta, cut.JobID)
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil
		}
		result.Source = source
		return errors.WithStack(err)
	})
	if err != nil {
		return result, err
	}
	watermark := target.Watermark
	if result.Source.Frozen.Index != 0 {
		watermark = result.Source.TargetWatermark
	}
	admit := rt.BootstrapDomain.OperationAdmission
	if result.Source.CutEntry.Index == 0 {
		result.Source, err = participant.AdvanceV4SourcePreparation(ctx, cut, watermark, admit)
		return result, errors.WithStack(err)
	}
	// Page and generation limits bound the initial planning pass. The source
	// measures every bracket and reserves the resulting allowances in Raft.
	const scanRows, rows, keyBytes, pageBytes = 128, 64, 8 << 10, 64 << 10
	const generationRows, generationBytes, maxPages = 1024, 1 << 20, 16
	ceiling := kv.V4TargetBracket{
		Profile:    store.MigrationV4PageLimits{ScanRows: scanRows, Rows: rows, KeyBytes: keyBytes, Bytes: pageBytes},
		Generation: store.GenerationCapacity{Rows: generationRows, Bytes: generationBytes}, MaxPages: maxPages,
	}
	source, plan, err := participant.PrepareV4MigrationSourceWithCapacity(ctx, cut, watermark, target.Hold, ceiling, admit)
	return protectedV4SourcePlan{Source: source, Brackets: plan.TargetBrackets, Terminal: plan.Terminal}, errors.WithStack(err)
}

func decodeV4Step(raw []byte, value any) error {
	if err := json.Unmarshal(raw, value); err != nil {
		return errors.Join(kv.ErrInvalidRequest, err)
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, raw) {
		return errors.Join(kv.ErrInvalidRequest, err)
	}
	return nil
}

func v4ParticipantRPCError(code codes.Code, cause error) error {
	return errors.Join(status.Error(code, cause.Error()), cause)
}

func (p *protectedV4Participants) call(ctx context.Context, req *pb.MigrationV4ParticipantStepRequest) (*pb.MigrationV4ParticipantStepResponse, string, error) {
	reply, err := p.runLocalStep(ctx, req, 0)
	if err == nil || !errors.Is(err, raftengine.ErrNotLeader) {
		return reply, "", err
	}
	network := p.root.BootstrapNetwork
	if network == nil {
		return nil, "", err
	}
	addresses := network.MigrationV4CatalogPeerAddresses(p.root.Spec.ID)
	found, address, peerErr := p.callV4ParticipantPeers(ctx, req.GetParticipantGroupId(), addresses,
		func(attempt context.Context, address string) (*pb.MigrationV4ParticipantStepResponse, error) {
			reply, err := network.Control.RunMigrationV4ParticipantStep(attempt, p.root.Spec.ID, address, req)
			return reply, errors.WithStack(err)
		})
	if peerErr != nil {
		return nil, "", peerErr
	}
	if found == nil {
		return nil, "", err
	}
	return found, address, nil
}

func (p *protectedV4Participants) callV4ParticipantPeers(ctx context.Context, group uint64, addresses []string,
	invoke func(context.Context, string) (*pb.MigrationV4ParticipantStepResponse, error),
) (*pb.MigrationV4ParticipantStepResponse, string, error) {
	preferred, _ := p.preferredPeers.Load(group)
	address, _ := preferred.(string)
	preferV4ParticipantPeer(addresses, address)
	var lastErr error
	for _, address := range addresses {
		attempt, cancel := context.WithTimeout(ctx, protectedV4ParticipantRecoveryTimeout)
		reply, err := invoke(attempt, address)
		cancel()
		if err == nil {
			p.preferredPeers.Store(group, address)
			return reply, address, nil
		}
		if !retryV4ParticipantPeer(err) {
			return nil, "", err
		}
		lastErr = errors.Join(lastErr, err)
		if ctx.Err() != nil {
			return nil, "", errors.Join(lastErr, ctx.Err())
		}
	}
	return nil, "", lastErr
}

func preferV4ParticipantPeer(addresses []string, preferred string) {
	if index := slices.Index(addresses, preferred); index > 0 {
		addresses[0], addresses[index] = addresses[index], addresses[0]
	}
}

func retryV4ParticipantPeer(err error) bool {
	code := status.Code(err)
	return code == codes.DeadlineExceeded || code == codes.Unavailable || code == codes.Unimplemented ||
		errors.IsAny(err, peersession.ErrDenied, peersession.ErrClosed)
}

func readV4Export(ctx context.Context, rt *clusterbootstrap.GroupRuntime, meta store.RaftControlMetadataStore,
	cut distribution.MigrationCut, position protectedV4ExportPosition,
) (protectedV4Export, error) {
	var export protectedV4Export
	err := readV4Participant(ctx, rt, func(read context.Context) error {
		prepare, err := kv.ReadV4SourcePreparation(read, meta, cut.JobID)
		if err != nil {
			return errors.WithStack(err)
		}
		if err := kv.CheckV4SourceExportBinding(cut, prepare.TargetWatermark, prepare); err != nil {
			return errors.WithStack(err)
		}
		bracket, err := kv.ReadV4SourceExportOpening(read, meta, migrationwire.Codec{}, cut, prepare, position.Bracket)
		if err != nil {
			return errors.WithStack(err)
		}
		export.Opening = bracket.Header
		export.Checkpoint, err = kv.ReadV4SourceExportCheckpoint(read, meta, cut.JobID, position.Bracket, position.Sequence)
		return errors.WithStack(err)
	})
	return export, err
}
