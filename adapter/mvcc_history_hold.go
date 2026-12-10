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
	conf, err := i.mvccHistoryConfiguration()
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

func (i *Internal) mvccHistoryConfiguration() (raftengine.NativeConfiguration, error) {
	reader, ok := i.leader.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	if !ok {
		return raftengine.NativeConfiguration{}, errors.WithStack(store.ErrNotSupported)
	}
	conf, _, valid := reader.NativeConfigurationSnapshot()
	if !valid || conf.Index == 0 || conf.AutoLeave || len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 ||
		len(conf.Voters) == 0 || len(conf.Voters)+len(conf.Learners) != len(conf.Members) {
		return conf, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return conf, nil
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
		acks, err := i.collectMVCCHistoryReports(ctx, conf, hold)
		if err != nil {
			return hold, err
		}
		hold.Floor = 1
		for _, ack := range acks {
			hold.Floor = max(hold.Floor, ack.Watermarks.Pending, ack.Watermarks.Committed)
		}
		if hold.Floor > oldest {
			cleanup := hold
			cleanup.Floor = 0
			return hold, errors.Join(store.ErrStaleMVCCHistoryHold, i.proposeMVCCHistoryHold(ctx,
				kv.MVCCHistoryHoldCommand{Hold: cleanup, Phase: store.MVCCHistoryRelease}))
		}
		if err := i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{
			Hold: hold, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: oldest, Acknowledgments: acks,
		}); err != nil {
			return hold, err
		}
	}
	if hold.Floor > oldest {
		return hold, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	_, err := i.collectMVCCHistoryReports(ctx, conf, hold)
	return hold, err
}

func (i *Internal) proposeMVCCHistoryHold(ctx context.Context, command kv.MVCCHistoryHoldCommand) error {
	payload, err := kv.MarshalMVCCHistoryHold(command)
	if err != nil {
		return errors.WithStack(err)
	}
	result, err := i.migrationProposer.ProposeAdmin(ctx, payload)
	if err != nil {
		return errors.WithStack(err)
	}
	if result != nil {
		if err, ok := result.Response.(error); ok {
			return errors.WithStack(err)
		}
		if _, ok := result.Response.(store.MVCCHistoryWatermarks); ok {
			return nil
		}
	}
	return errors.WithStack(store.ErrStaleMVCCHistoryHold)
}

func (i *Internal) collectMVCCHistoryReports(ctx context.Context, conf raftengine.NativeConfiguration,
	hold store.MVCCHistoryHold,
) ([]kv.MVCCHistoryAcknowledgment, error) {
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
			ack, err := i.fetchMVCCHistoryReport(probeCtx, member, hold, body)
			acks[j] = ack
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, errors.WithStack(err)
	}
	return acks, nil
}

func (i *Internal) fetchMVCCHistoryReport(ctx context.Context, member raftengine.NativeConfigurationMember,
	hold store.MVCCHistoryHold, body []byte,
) (kv.MVCCHistoryAcknowledgment, error) {
	attempt, cancel := context.WithTimeout(ctx, namespaceProbeTimeout)
	defer cancel()
	resp, err := i.mvccHistoryProbe(attempt, member.Address, &pb.ProbeMigrationStateRequest{
		JobId: hold.Source.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD, MvccHistoryHold: body,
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
	after := i.migrationAppliedConfigurationIndex()
	ready := exists && before == after && i.matchesMVCCHistoryProbe(req, want, hold, after)
	return &pb.ProbeMigrationStateResponse{Ready: ready, AppliedConfigurationIndex: after, MvccHistoryReplica: replica.MVCCHistoryReplica(),
		MvccHistoryPrepareIndex: hold.PrepareIndex, MvccHistoryPendingTs: report.Pending, MvccHistoryRetainedTs: report.Committed}, nil
}

func (i *Internal) matchesMVCCHistoryProbe(req *pb.ProbeMigrationStateRequest, want, hold store.MVCCHistoryHold, index uint64) bool {
	return index == want.ConfigurationIndex && want.Source.SourceGroupID == i.migrationExportGroupID &&
		want.Source.JobID == req.GetJobId() && hold.SameHistoryJob(want) && hold.PrepareIndex == want.PrepareIndex && hold.Floor == want.Floor
}
