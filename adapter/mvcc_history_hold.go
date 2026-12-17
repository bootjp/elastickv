package adapter

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

type mvccHistoryPeerProbe func(context.Context, string, *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error)

func WithMVCCHistoryPeers(migrationToken string, dialOptions ...kv.GRPCDialOptionsForAddress) InternalOption {
	return func(i *Internal) {
		if migrationToken == "" {
			return
		}
		i.mvccHistoryProbe = func(ctx context.Context, address string, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
			conn, err := kv.NewGRPCClient(address, dialOptions...)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			defer conn.Close()
			return newSplitMigrationInternalClient(conn, migrationToken).ProbeMigrationState(ctx, req)
		}
	}
}

// MVCCHistoryHoldRequest opens or resumes a retention contract using the
// leader's current configuration. The caller never supplies acknowledgments.
type MVCCHistoryHoldRequest struct {
	Hold             store.MVCCHistoryHold
	OldestRequiredTS uint64
	Release          bool
	Reclamation      *store.MVCCHistoryReclamation
}

func (i *Internal) confirmMVCCHistoryHold(ctx context.Context, req *pb.CleanupMigrationRequest) (*pb.CleanupMigrationResponse, error) {
	var request MVCCHistoryHoldRequest
	err := json.Unmarshal(req.GetMvccHistoryHold(), &request)
	if err == nil && request.Reclamation != nil {
		if request.Hold.Source.JobID != 0 || request.Release || request.OldestRequiredTS != 0 {
			return nil, errors.WithStack(kv.ErrInvalidRequest)
		}
		return i.reclaimMVCCHistory(ctx, req, *request.Reclamation)
	}
	if err != nil || !i.validMVCCHistoryHoldRequest(req, request) {
		return nil, errors.Join(kv.ErrInvalidRequest, err)
	}
	return i.confirmOrReleaseMVCCHistoryHold(ctx, request)
}

func (i *Internal) validMVCCHistoryHoldRequest(req *pb.CleanupMigrationRequest, request MVCCHistoryHoldRequest) bool {
	return req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_UNSPECIFIED &&
		request.Hold.Source.JobID == req.GetJobId() && request.Hold.Source.SourceGroupID == i.migrationExportGroupID &&
		request.Hold.PrepareIndex == 0 && request.Hold.Floor == 0 && (request.Release || request.OldestRequiredTS != 0)
}

func (i *Internal) confirmOrReleaseMVCCHistoryHold(ctx context.Context, request MVCCHistoryHoldRequest) (*pb.CleanupMigrationResponse, error) {
	if err := i.verifyInternalLeader(ctx); err != nil {
		return nil, err
	}
	reader, ok := i.store.(store.MVCCHistoryRetainer)
	if !ok || i.mvccHistoryProbe == nil || i.migrationProposer == nil {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	conf, err := i.mvccHistoryHoldConfiguration(request)
	if err != nil {
		return nil, err
	}
	request.Hold.ConfigurationIndex = conf.Index
	hold, err := i.startOrReadMVCCHistoryHold(ctx, reader, request)
	if err != nil {
		return nil, err
	}
	if request.Release {
		return &pb.CleanupMigrationResponse{}, i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{
			Hold: hold, Phase: store.MVCCHistoryRelease, ReleaseConfigurationIndex: conf.Index,
		})
	}
	hold, err = i.confirmMVCCHistoryFloor(ctx, conf, hold, request.OldestRequiredTS)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(hold)
	return &pb.CleanupMigrationResponse{MvccHistoryHold: encoded}, errors.WithStack(err)
}

func (i *Internal) mvccHistoryHoldConfiguration(request MVCCHistoryHoldRequest) (raftengine.NativeConfiguration, error) {
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return conf, err
	}
	if expected := request.Hold.ConfigurationIndex; !request.Release && expected != 0 && expected != conf.Index {
		return conf, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return conf, nil
}

func (i *Internal) mvccHistoryConfiguration() (raftengine.NativeConfiguration, error) {
	reader, ok := i.leader.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	if !ok {
		return raftengine.NativeConfiguration{}, errors.WithStack(store.ErrNotSupported)
	}
	conf, _, valid := reader.NativeConfigurationSnapshot()
	if !valid || conf.Index == 0 || conf.AutoLeave || len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 ||
		len(conf.Voters) == 0 || !completeHistoryRoster(conf) {
		return conf, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return conf, nil
}

// A member count alone permits a duplicate voter or an unconfigured peer
// to substitute for a learner in every round of probing.
func completeHistoryRoster(conf raftengine.NativeConfiguration) bool {
	if len(conf.Voters)+len(conf.Learners) != len(conf.Members) {
		return false
	}
	members := make(map[uint64]bool, len(conf.Members))
	for _, member := range conf.Members {
		if member.ID == 0 || member.Address == "" || members[member.ID] {
			return false
		}
		members[member.ID] = true
	}
	for _, role := range [][]uint64{conf.Voters, conf.Learners} {
		for _, id := range role {
			if !members[id] {
				return false
			}
			delete(members, id)
		}
	}
	return true
}

func (i *Internal) checkHistoryConfiguration(expected raftengine.NativeConfiguration) error {
	current, err := i.mvccHistoryConfiguration()
	if err != nil {
		return err
	}
	if !kv.MVCCActivationConfigurationMatches(expected, current) {
		return errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return nil
}

func (i *Internal) startOrReadMVCCHistoryHold(ctx context.Context, reader store.MVCCHistoryRetainer,
	request MVCCHistoryHoldRequest,
) (store.MVCCHistoryHold, error) {
	hold, _, present, err := reader.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return hold, errors.WithStack(err)
	}
	if !present && !request.Release {
		if err := i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{Hold: request.Hold, Phase: store.MVCCHistoryPrepare}); err != nil {
			return hold, err
		}
		hold, _, present, err = reader.ReadMVCCHistoryHold(ctx)
		if err != nil {
			return hold, errors.WithStack(err)
		}
	}
	if request.Release {
		// An ordinary configuration change fences off old plans. Let the
		// current leader release the exact now-stale hold and retry the job.
		request.Hold.ConfigurationIndex = hold.ConfigurationIndex
	}
	if !present || !hold.SameHistoryJob(request.Hold) {
		return hold, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	return hold, nil
}

func (i *Internal) confirmMVCCHistoryFloor(ctx context.Context, conf raftengine.NativeConfiguration,
	hold store.MVCCHistoryHold, oldest uint64,
) (store.MVCCHistoryHold, error) {
	if hold.Floor == 0 {
		var err error
		hold, err = i.publishPreparedMVCCHistoryFloor(ctx, conf, hold, oldest)
		if err != nil {
			return hold, err
		}
	}
	if hold.Floor > oldest {
		return hold, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	reports, err := i.collectMVCCHistoryReports(ctx, conf, hold, 0)
	if err != nil {
		return hold, err
	}
	for _, report := range reports {
		if report.Watermarks.Committed != hold.Floor || report.Watermarks.Pending != 0 {
			return hold, errors.WithStack(store.ErrStaleMVCCHistoryHold)
		}
	}
	return hold, nil
}

func (i *Internal) publishPreparedMVCCHistoryFloor(ctx context.Context, conf raftengine.NativeConfiguration,
	hold store.MVCCHistoryHold, oldest uint64,
) (store.MVCCHistoryHold, error) {
	acks, err := i.collectMVCCHistoryReports(ctx, conf, hold, 0)
	if err != nil {
		return hold, err
	}
	hold.Floor = 1
	for _, ack := range acks {
		hold.Floor = max(hold.Floor, ack.Watermarks.Pending, ack.Watermarks.Committed)
	}
	if err := i.confirmPreparedMVCCHistoryFloor(ctx, conf, hold, oldest, acks); err != nil {
		if errors.Is(err, kv.ErrMigrationConfigurationChanged) {
			return hold, err
		}
		prepared := hold
		prepared.Floor = 0
		return hold, errors.Join(err, i.proposeMVCCHistoryHold(ctx,
			kv.MVCCHistoryHoldCommand{Hold: prepared, Phase: store.MVCCHistoryRelease}))
	}
	return hold, nil
}

func (i *Internal) confirmPreparedMVCCHistoryFloor(ctx context.Context, conf raftengine.NativeConfiguration,
	hold store.MVCCHistoryHold, oldest uint64, acks []kv.MVCCHistoryAcknowledgment,
) error {
	if hold.Floor > oldest {
		return errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	// The prepared replicas have frozen local GC. Check the agreed
	// floor against read/backup pins before publishing it.
	if hold.Floor > 1 {
		if _, err := i.collectMVCCHistoryReports(ctx, conf, hold, hold.Floor); err != nil {
			return err
		}
	}
	return i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: oldest, Acknowledgments: acks,
	})
}

func (i *Internal) proposeMVCCHistoryHold(ctx context.Context, command kv.MVCCHistoryHoldCommand) error {
	ctx, err := i.admitV4History(ctx, &command)
	if err != nil {
		return err
	}
	payload, err := kv.MarshalMVCCHistoryHold(command)
	if err != nil {
		return errors.WithStack(err)
	}
	response, err := i.proposeMigrationCommand(ctx, payload, "MVCC history hold")
	if err != nil {
		return errors.WithStack(err)
	}
	if err, ok := response.(error); ok {
		return errors.WithStack(err)
	}
	if _, ok := response.(store.MVCCHistoryWatermarks); ok {
		return nil
	}
	return errors.WithStack(store.ErrStaleMVCCHistoryHold)
}

func (i *Internal) collectMVCCHistoryReports(ctx context.Context, conf raftengine.NativeConfiguration,
	hold store.MVCCHistoryHold, floor uint64,
) ([]kv.MVCCHistoryAcknowledgment, error) {
	if hold.ConfigurationIndex != conf.Index {
		return nil, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	if err := i.checkHistoryConfiguration(conf); err != nil {
		return nil, err
	}
	body, err := json.Marshal(hold)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	members := slices.Clone(conf.Members)
	slices.SortFunc(members, func(a, b raftengine.NativeConfigurationMember) int { return cmp.Compare(a.ID, b.ID) })
	acks := make([]kv.MVCCHistoryAcknowledgment, len(members))
	group, probeCtx := errgroup.WithContext(ctx)
	group.SetLimit(namespaceProbeConcurrency)
	for j, member := range members {
		group.Go(func() error {
			ack, err := i.fetchMVCCHistoryReport(probeCtx, member, hold, body, floor)
			acks[j] = ack
			return err
		})
	}
	probeErr := group.Wait()
	if err := errors.Join(probeErr, i.checkHistoryConfiguration(conf)); err != nil {
		return nil, err
	}
	return acks, nil
}

func (i *Internal) fetchMVCCHistoryReport(ctx context.Context, member raftengine.NativeConfigurationMember,
	hold store.MVCCHistoryHold, body []byte, floor uint64,
) (kv.MVCCHistoryAcknowledgment, error) {
	attempt, cancel := context.WithTimeout(ctx, namespaceProbeTimeout)
	defer cancel()
	resp, err := i.mvccHistoryProbe(attempt, member.Address, &pb.ProbeMigrationStateRequest{
		JobId: hold.Source.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD, MvccHistoryHold: body,
		ReadDrainMinTs: floor,
	})
	if err != nil {
		return kv.MVCCHistoryAcknowledgment{}, errors.WithStack(err)
	}
	if !resp.GetReady() || resp.GetMvccHistoryReplica() != member.ID || resp.GetMvccHistoryPrepareIndex() != hold.PrepareIndex ||
		resp.GetAppliedConfigurationIndex() != hold.ConfigurationIndex {
		return kv.MVCCHistoryAcknowledgment{}, errors.Wrapf(store.ErrStaleMVCCHistoryHold, "replica %d did not acknowledge the history hold", member.ID)
	}
	return kv.MVCCHistoryAcknowledgment{Replica: member.ID, PrepareIndex: hold.PrepareIndex, Watermarks: store.MVCCHistoryWatermarks{
		Pending: resp.GetMvccHistoryPendingTs(), Committed: resp.GetMvccHistoryRetainedTs(),
	}}, nil
}

func (i *Internal) probeMVCCHistoryHold(ctx context.Context, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
	var probe mvccReclamationProbe
	if err := json.Unmarshal(req.GetMvccHistoryHold(), &probe); err != nil {
		return nil, errors.Join(kv.ErrInvalidRequest, err)
	}
	if probe.Reclamation != nil {
		return i.probeMVCCReclamation(ctx, req, *probe.Reclamation)
	}
	var want store.MVCCHistoryHold
	if err := json.Unmarshal(req.GetMvccHistoryHold(), &want); err != nil {
		return nil, errors.Join(kv.ErrInvalidRequest, err)
	}
	reader, canRead := i.store.(store.MVCCHistoryRetainer)
	replica, identified := i.leader.(interface{ MVCCHistoryReplica() uint64 })
	if !canRead || !identified {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	before := i.migrationAppliedConfigurationIndex()
	hold, report, exists, err := reader.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	want, readSafe := i.mvccHistoryProbeFloor(want, req.GetReadDrainMinTs())
	after := i.migrationAppliedConfigurationIndex()
	ready := readSafe && exists && before == after && i.matchesMVCCHistoryProbe(req, want, hold, after)
	return &pb.ProbeMigrationStateResponse{Ready: ready, AppliedConfigurationIndex: after, MvccHistoryReplica: replica.MVCCHistoryReplica(),
		MvccHistoryPrepareIndex: hold.PrepareIndex, MvccHistoryPendingTs: report.Pending, MvccHistoryRetainedTs: report.Committed}, nil
}

func (i *Internal) matchesMVCCHistoryProbe(req *pb.ProbeMigrationStateRequest, want, hold store.MVCCHistoryHold, index uint64) bool {
	return index == want.ConfigurationIndex && want.Source.SourceGroupID == i.migrationExportGroupID &&
		want.Source.JobID == req.GetJobId() && hold.SameHistoryJob(want) && hold.PrepareIndex == want.PrepareIndex && hold.Floor == want.Floor
}

func (i *Internal) mvccHistoryProbeFloor(want store.MVCCHistoryHold, requestedFloor uint64) (store.MVCCHistoryHold, bool) {
	readSafe := true
	if floor := requestedFloor; floor != 0 {
		oldest := i.readTracker.OldestForGroup(i.migrationExportGroupID)
		readSafe = want.Floor == floor && (oldest == 0 || oldest >= floor)
		// The candidate floor appears in the probe, while the durable hold is
		// still prepared. Peers that only understand confirmation probes
		// cannot acknowledge this request against a prepared hold.
		want.Floor = 0
	}
	return want, readSafe
}
