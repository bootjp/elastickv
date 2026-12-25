package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
)

func (p *protectedV4Participants) request(ctx context.Context, cut distribution.MigrationCut,
	group uint64, step pb.MigrationV4ParticipantStep, params, result any,
) error {
	digest, err := cut.ReservationDigest()
	if err != nil {
		return errors.WithStack(err)
	}
	req := &pb.MigrationV4ParticipantStepRequest{
		ParticipantGroupId: group, Step: step, JobId: cut.JobID, ReservationDigest: digest[:],
	}
	if params != nil {
		req.Parameters, err = json.Marshal(params)
		if err != nil {
			return errors.WithStack(err)
		}
	}
	reply, _, err := p.call(ctx, req)
	if err != nil {
		return err
	}
	if err := v4RejectionFromReply(step, reply.GetRejection()); err != nil || result == nil {
		return err
	}
	return decodeV4Step(reply.GetApplied(), result)
}

var errInvalidV4ParticipantReply = errors.New("invalid V4 participant reply")

type v4DefinitiveParticipantRejection struct {
	cause error
}

func (e *v4DefinitiveParticipantRejection) Error() string { return e.cause.Error() }
func (e *v4DefinitiveParticipantRejection) Unwrap() error { return e.cause }

func v4RejectionFromReply(step pb.MigrationV4ParticipantStep, rejection pb.MigrationV4ParticipantRejection) error {
	switch rejection {
	case pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_NONE:
		return nil
	case pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_CAPACITY:
		return v4CapacityRejection(step)
	case pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_WATERMARK_EXCEEDED:
		if step == v4PrepareTarget {
			return &v4DefinitiveParticipantRejection{cause: kv.ErrV4TargetWatermarkExceeded}
		}
	}
	return errors.WithStack(errInvalidV4ParticipantReply)
}

func v4CapacityRejection(step pb.MigrationV4ParticipantStep) error {
	switch step {
	case v4HoldHistory, v4PrepareSource, v4PrepareTarget, v4ExportPage:
		return &v4DefinitiveParticipantRejection{cause: store.ErrInvalidExportBudget}
	case v4CheckLeader, v4ReadExport, v4ReadSourceSeals, v4ReadSeals, pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_UNSPECIFIED:
		return errors.WithStack(errInvalidV4ParticipantReply)
	default:
		return errors.WithStack(errInvalidV4ParticipantReply)
	}
}

func (p *protectedV4Participants) locate(ctx context.Context, group uint64) (string, error) {
	req := &pb.MigrationV4ParticipantStepRequest{ParticipantGroupId: group, Step: v4CheckLeader}
	reply, address, err := p.call(ctx, req)
	if err != nil {
		return "", err
	}
	return address, v4RejectionFromReply(v4CheckLeader, reply.GetRejection())
}

const protectedV4ActiveJobs = 8

// Keep recently observed pending jobs in the runner so progress on a live job
// does not wait for another full walk of immutable historical reservations.
type protectedV4Pending struct {
	before  uint64
	active  []distribution.MigrationCut
	replace int
}

func (p *protectedV4Participants) runPendingMigration(ctx context.Context, routes *distribution.Engine, coord kv.Coordinator,
	queue *protectedV4Pending,
) error {
	if !p.currentCatalogLeader(0) {
		*queue = protectedV4Pending{}
		return nil
	}
	// Capture the hint before the catalog barrier. A reservation committed
	// after that read leaves its hint for the next tick.
	recent := p.newReservation.Swap(0)
	read, finish, ts, err := beginProtectedV4RecoveryRead(ctx, p.root)
	if err == nil {
		err = finish(queue.refresh(read, p.catalog, ts, recent))
	}
	if err != nil {
		p.newReservation.CompareAndSwap(0, recent)
		return errors.WithStack(err)
	}
	var result error
	for _, cut := range queue.active {
		attempt, cancel := context.WithTimeout(ctx, time.Minute)
		err := p.advanceMigration(attempt, routes, coord, cut)
		var rejected *v4DefinitiveParticipantRejection
		if errors.As(err, &rejected) {
			// Only an explicit participant rejection can select this path.
			// The guarded catalog command arbitrates against any COMMIT.
			abort := newProtectedV4Abandon(p.root, p.catalog, routes, coord)
			err = errors.Join(err, abort(attempt, cut.JobID))
		}
		cancel()
		if err != nil {
			result = errors.Join(result, errors.Wrapf(err, "protected migration job %d", cut.JobID))
		}
	}
	return result
}

func (q *protectedV4Pending) refresh(ctx context.Context, catalog *distribution.CatalogStore, ts, recent uint64) error {
	active, err := liveV4QueuedMigrations(ctx, catalog, ts, q.active)
	if err != nil {
		return err
	}
	q.active = active
	if err := q.rememberRecent(ctx, catalog, ts, recent); err != nil {
		return err
	}
	page, before, err := catalog.ScanPendingMigrationV4At(ctx, ts, q.before)
	if err != nil {
		return errors.WithStack(err)
	}
	q.before = before
	for _, candidate := range page {
		if q.remember(candidate, recent) && len(q.active) == protectedV4ActiveJobs {
			// Keep probing older reservations even when all slots are in
			// use. A queued job can be waiting on an older job's hold.
			q.before = candidate.JobID
			break
		}
	}
	return nil
}

func (q *protectedV4Pending) rememberRecent(ctx context.Context, catalog *distribution.CatalogStore, ts, recent uint64) error {
	if recent == 0 {
		return nil
	}
	cut, pending, err := catalog.PendingMigrationV4At(ctx, recent, ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if pending {
		q.remember(cut, 0)
	}
	return errors.WithStack(err)
}

func (q *protectedV4Pending) remember(cut distribution.MigrationCut, recent uint64) bool {
	if slices.ContainsFunc(q.active, func(prior distribution.MigrationCut) bool { return prior.JobID == cut.JobID }) {
		return false
	}
	if len(q.active) < protectedV4ActiveJobs {
		q.active = append(q.active, cut)
		return true
	}
	if q.active[q.replace].JobID == recent {
		q.replace = (q.replace + 1) % protectedV4ActiveJobs
	}
	q.active[q.replace] = cut
	q.replace = (q.replace + 1) % protectedV4ActiveJobs
	return true
}

func liveV4QueuedMigrations(ctx context.Context, catalog *distribution.CatalogStore, ts uint64,
	checked []distribution.MigrationCut,
) ([]distribution.MigrationCut, error) {
	active := make([]distribution.MigrationCut, 0, len(checked))
	for _, prior := range checked {
		cut, pending, err := catalog.PendingMigrationV4At(ctx, prior.JobID, ts)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if pending {
			active = append(active, cut)
		}
	}
	return active, nil
}

func (p *protectedV4Participants) advanceMigration(ctx context.Context, routes *distribution.Engine, coord kv.Coordinator,
	cut distribution.MigrationCut,
) error {
	target, err := p.holdMigrationHistory(ctx, cut)
	if err != nil {
		return err
	}
	var prepared protectedV4SourcePlan
	if err := p.request(ctx, cut, cut.Source.GroupID, v4PrepareSource, target, &prepared); err != nil {
		return err
	}
	if prepared.Source.PrepareEntry.Index == 0 {
		return nil
	}
	if err := p.request(ctx, cut, cut.TargetGroup, v4PrepareTarget, prepared, nil); err != nil {
		return err
	}
	var targetSeals protectedV4TargetSeals
	if err := p.request(ctx, cut, cut.TargetGroup, v4ReadSeals, nil, &targetSeals); err != nil {
		return err
	}
	if len(targetSeals.Seals) != len(prepared.Brackets) || targetSeals.RedisFenceFloor != prepared.Source.RedisFenceFloor {
		return distribution.ErrMigrationDecision
	}
	if missing := slices.Index(targetSeals.Seals, [32]byte{}); missing != -1 {
		return p.transferBracket(ctx, cut, prepared, prepared.Brackets[missing])
	}
	var sourceSeals protectedV4SourceSeals
	if err := p.request(ctx, cut, cut.Source.GroupID, v4ReadSourceSeals, nil, &sourceSeals); err != nil {
		return err
	}
	return p.commitMigration(ctx, routes, coord, cut, sourceSeals, targetSeals)
}

func (p *protectedV4Participants) holdMigrationHistory(ctx context.Context, cut distribution.MigrationCut) (protectedV4History, error) {
	// Each group holds one history job. A stable locking order prevents
	// reciprocal migrations from acquiring one hold each and blocking forever.
	var target protectedV4History
	for _, group := range [2]uint64{min(cut.Source.GroupID, cut.TargetGroup), max(cut.Source.GroupID, cut.TargetGroup)} {
		var observed protectedV4History
		if err := p.request(ctx, cut, group, v4HoldHistory, nil, &observed); err != nil {
			return target, err
		}
		if group == cut.TargetGroup {
			target = observed
		}
	}
	return target, nil
}

func (p *protectedV4Participants) transferBracket(ctx context.Context, cut distribution.MigrationCut,
	prepared protectedV4SourcePlan, opening kv.V4TargetBracket,
) error {
	header, id, err := v4OpeningDigest(opening.Header)
	if err != nil {
		return err
	}
	position := protectedV4ExportPosition{Watermark: prepared.Source.TargetWatermark, Bracket: id}
	for seq := uint64(1); seq <= opening.MaxPages; seq++ {
		position.Sequence = seq
		var seal []byte
		if err := p.request(ctx, cut, cut.Source.GroupID, v4ExportPage, position, &seal); err != nil {
			return err
		}
		if len(seal) != 0 {
			return p.sendV4Bracket(ctx, cut, position, opening.Header, seal, header)
		}
	}
	return errors.WithStack(store.ErrInvalidExportBudget)
}

func (p *protectedV4Participants) sendV4Bracket(ctx context.Context, cut distribution.MigrationCut,
	position protectedV4ExportPosition, opening, seal []byte, digest [32]byte,
) error {
	address, err := p.locate(ctx, cut.TargetGroup)
	if err != nil {
		return err
	}
	var client pb.MigrationV4Client = localV4TransferClient{participants: p, job: cut.JobID, bracket: position.Bracket}
	if address != "" {
		client = pb.NewMigrationV4Client(v4TransferConnection{participants: p, address: address, job: cut.JobID, bracket: position.Bracket})
	}
	source := adapter.CommittedBracket{Header: opening, Seal: seal}
	source.Page = func(ctx context.Context, header [32]byte, sequence uint64) ([]byte, error) {
		if header != digest || sequence == 0 || sequence > position.Sequence {
			return nil, store.ErrMigrationOwnership
		}
		var export protectedV4Export
		req := protectedV4ExportPosition{Bracket: position.Bracket, Sequence: sequence}
		err := p.request(ctx, cut, cut.Source.GroupID, v4ReadExport, req, &export)
		return export.Checkpoint.Canonical, err
	}
	_, err = adapter.TransferCommittedBracket(ctx, client, source)
	return errors.WithStack(err)
}

type protectedV4SourceSeals struct {
	Preparation, Manifest [32]byte
	Fence                 uint64
	Seals                 []distribution.MigrationSeal
}

func (p *protectedV4Participants) commitMigration(ctx context.Context, routes *distribution.Engine, coord kv.Coordinator,
	cut distribution.MigrationCut, source protectedV4SourceSeals, target protectedV4TargetSeals,
) error {
	if len(source.Seals) == 0 || len(source.Seals) != len(target.Seals) {
		return distribution.ErrMigrationDecision
	}
	cut.SourcePrepare, cut.TargetPrepare = source.Preparation, target.Preparation
	cut.FenceTS, cut.TargetWatermark = source.Fence, target.Watermark
	pair := kv.V4CatalogCommit{
		Source: distribution.MigrationDecision{Cut: cut, Manifest: source.Manifest, Exports: source.Seals},
		Target: distribution.MigrationDecision{Cut: cut, Manifest: source.Manifest, Exports: slices.Clone(source.Seals)},
	}
	for idx, seal := range target.Seals {
		pair.Target.Exports[idx].Seal = seal
	}
	route, version, found := routes.GetRouteWithVersion(distribution.CatalogVersionKey())
	if !found || route.GroupID != p.root.Spec.ID || route.State != distribution.RouteStateActive {
		return distribution.ErrMigrationDecision
	}
	ts, err := kv.NextTimestampAfterThrough(ctx, coord, max(p.root.Store.LastCommitTS(), cut.FenceTS), "protected migration COMMIT")
	if err != nil {
		return errors.WithStack(err)
	}
	intent := kv.MigrationV4CatalogCommand{CatalogRouteID: route.RouteID, ExpectedVersion: version, CommitTS: ts, Commit: &pair}
	operation, err := protectedV4CatalogOperationID(intent)
	if err != nil {
		return err
	}
	_, err = proposeV4CatalogCommit(ctx, p.root, intent, operation)
	return err
}

func protectedV4CatalogOperationID(intent kv.MigrationV4CatalogCommand) (raftbootstrap.OperationID, error) {
	var op raftbootstrap.OperationID
	raw, err := kv.MarshalMigrationV4CatalogCommand(intent)
	if err != nil {
		return op, errors.WithStack(err)
	}
	digest := sha256.Sum256(raw)
	copy(op[:], digest[:])
	return op, nil
}

func protectedV4SplitOption(root *clusterbootstrap.GroupRuntime, catalog *distribution.CatalogStore,
	runtimes []*clusterbootstrap.GroupRuntime, token string, ready adapter.MigrationReadinessGate, routes *distribution.Engine, coord kv.Coordinator,
) adapter.DistributionServerOption {
	return func(server *adapter.DistributionServer) {
		recover := newProtectedV4Recovery(root, catalog, runtimes)
		abandon := newProtectedV4Abandon(root, catalog, routes, coord)
		if root.BootstrapDomain == nil || token == "" {
			adapter.WithProtectedSplitRecovery(recover, abandon)(server)
			return
		}
		participants := &protectedV4Participants{root: root, catalog: catalog, runtimes: runtimes, token: token}
		var serial sync.Mutex
		var pending protectedV4Pending
		adapter.WithProtectedSplitRecovery(func(ctx context.Context) error {
			serial.Lock()
			defer serial.Unlock()
			terminalErr := recover(ctx)
			if ready.Check(ctx) != nil {
				return terminalErr
			}
			pendingErr := participants.runPendingMigration(ctx, routes, coord, &pending)
			return errors.Join(terminalErr, pendingErr)
		}, abandon)(server)
		adapter.WithProtectedSplitStart(func(ctx context.Context, req *pb.StartSplitMigrationRequest) (*pb.StartSplitMigrationResponse, error) {
			if err := ready.Check(ctx); err != nil {
				return nil, v4ParticipantRPCError(codes.FailedPrecondition, err)
			}
			return participants.startSplit(ctx, routes, coord, req)
		})(server)
	}
}
