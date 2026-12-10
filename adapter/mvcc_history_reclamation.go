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

type mvccReclamationProbe struct {
	Reclamation *store.MVCCHistoryReclamation
}

func (i *Internal) reclaimMVCCHistory(ctx context.Context, req *pb.CleanupMigrationRequest, requested store.MVCCHistoryReclamation) (*pb.CleanupMigrationResponse, error) {
	if !i.validMVCCReclamationRequest(req, requested) {
		return nil, errors.WithStack(kv.ErrInvalidRequest)
	}
	if err := i.verifyInternalLeader(ctx); err != nil {
		return nil, err
	}
	reclaimer, ok := i.store.(store.MVCCHistoryReclaimer)
	if !ok || i.mvccHistoryProbe == nil || i.migrationProposer == nil {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return nil, err
	}
	reclaim, err := i.runMVCCReclamation(ctx, reclaimer, requested, conf)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(reclaim)
	return &pb.CleanupMigrationResponse{MvccHistoryHold: encoded}, errors.WithStack(err)
}

func (i *Internal) validMVCCReclamationRequest(req *pb.CleanupMigrationRequest, requested store.MVCCHistoryReclamation) bool {
	hold := requested.Hold
	return req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_UNSPECIFIED &&
		hold.Source.JobID == req.GetJobId() && hold.Source.SourceGroupID == i.migrationExportGroupID &&
		hold.PrepareIndex != 0 && hold.Floor != 0 && requested.DeleteIndex == 0
}

func (i *Internal) runMVCCReclamation(ctx context.Context, reclaimer store.MVCCHistoryReclaimer,
	requested store.MVCCHistoryReclamation, conf raftengine.NativeConfiguration,
) (store.MVCCHistoryReclamation, error) {
	reclaim, released, err := reclaimer.ReadMVCCHistoryReclamation(ctx, requested)
	if err != nil {
		return reclaim, errors.WithStack(err)
	}
	if reclaim.DeleteIndex == 0 {
		reclaim, err = i.beginMVCCHistoryReclamation(ctx, conf, reclaim)
		if err != nil {
			return reclaim, err
		}
	}
	acks, err := i.collectMVCCReclamation(ctx, conf, reclaim)
	if err != nil {
		return reclaim, err
	}
	if !released {
		reclaim, err = i.proposeMVCCReclamation(ctx, kv.MVCCHistoryReclamationCommand{
			Reclamation: reclaim, Configuration: conf.Index, Acknowledgments: acks,
		})
		if err != nil {
			return reclaim, err
		}
	}
	return reclaim, nil
}

func (i *Internal) beginMVCCHistoryReclamation(ctx context.Context, conf raftengine.NativeConfiguration,
	reclaim store.MVCCHistoryReclamation,
) (store.MVCCHistoryReclamation, error) {
	if conf.Index != reclaim.Hold.ConfigurationIndex {
		return reclaim, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	acks, err := i.collectMVCCReclamation(ctx, conf, reclaim)
	if err != nil {
		return reclaim, err
	}
	replicas := make([]uint64, len(acks))
	for j, ack := range acks {
		replicas[j] = ack.Replica
	}
	return i.proposeMVCCReclamation(ctx, kv.MVCCHistoryReclamationCommand{
		Reclamation: reclaim, Configuration: conf.Index, DrainedReplicas: replicas,
	})
}

func (i *Internal) proposeMVCCReclamation(ctx context.Context, cmd kv.MVCCHistoryReclamationCommand) (store.MVCCHistoryReclamation, error) {
	payload, err := kv.MarshalMVCCHistoryReclamation(cmd)
	if err != nil {
		return cmd.Reclamation, errors.WithStack(err)
	}
	result, err := i.migrationProposer.ProposeAdmin(ctx, payload)
	if err != nil {
		return cmd.Reclamation, errors.WithStack(err)
	}
	if result != nil {
		switch response := result.Response.(type) {
		case store.MVCCHistoryReclamation:
			return response, nil
		case error:
			return cmd.Reclamation, errors.WithStack(response)
		}
	}
	return cmd.Reclamation, errors.WithStack(store.ErrStaleMVCCHistoryHold)
}

func (i *Internal) collectMVCCReclamation(ctx context.Context, conf raftengine.NativeConfiguration,
	reclaim store.MVCCHistoryReclamation,
) ([]store.MVCCHistoryReclamationEvidence, error) {
	body, err := json.Marshal(mvccReclamationProbe{Reclamation: &reclaim})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	members := slices.Clone(conf.Members)
	slices.SortFunc(members, func(a, b raftengine.NativeConfigurationMember) int { return cmp.Compare(a.ID, b.ID) })
	acks := make([]store.MVCCHistoryReclamationEvidence, len(members))
	group, probeCtx := errgroup.WithContext(ctx)
	group.SetLimit(namespaceProbeConcurrency)
	for j, member := range members {
		group.Go(func() error {
			attempt, cancel := context.WithTimeout(probeCtx, namespaceProbeTimeout)
			defer cancel()
			resp, err := i.mvccHistoryProbe(attempt, member.Address, &pb.ProbeMigrationStateRequest{
				JobId: reclaim.Hold.Source.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD,
				RequireConfigurationIndex: true, ExpectedConfigurationIndex: conf.Index, MvccHistoryHold: body,
			})
			if err != nil {
				return errors.WithStack(err)
			}
			ack := store.MVCCHistoryReclamationEvidence{Replica: member.ID, DeleteIndex: reclaim.DeleteIndex}
			gen := resp.GetMvccReclamationGeneration()
			if !matchesMVCCReclamationReport(resp, ack, conf.Index, reclaim.Hold.PrepareIndex) {
				return errors.Wrapf(store.ErrMVCCHistoryRangeFence, "replica %d did not confirm MVCC reclamation", member.ID)
			}
			copy(ack.FSMGeneration[:], gen)
			acks[j] = ack
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, errors.WithStack(err)
	}
	return acks, nil
}

func matchesMVCCReclamationReport(resp *pb.ProbeMigrationStateResponse, ack store.MVCCHistoryReclamationEvidence, configuration, prepare uint64) bool {
	gen := resp.GetMvccReclamationGeneration()
	return resp.GetReady() && resp.GetMvccHistoryReplica() == ack.Replica && resp.GetAppliedConfigurationIndex() == configuration &&
		resp.GetMvccHistoryPrepareIndex() == prepare && resp.GetMvccReclamationDeleteIndex() == ack.DeleteIndex &&
		(ack.DeleteIndex == 0 || (len(gen) == len(ack.FSMGeneration) && [16]byte(gen) != [16]byte{}))
}

func (i *Internal) probeMVCCReclamation(ctx context.Context, req *pb.ProbeMigrationStateRequest,
	reclaim store.MVCCHistoryReclamation,
) (*pb.ProbeMigrationStateResponse, error) {
	reclaimer, ok := i.store.(store.MVCCHistoryReclaimer)
	replica, identified := i.leader.(interface{ MVCCHistoryReplica() uint64 })
	if !ok || !identified || i.readTracker == nil {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	before := i.migrationAppliedConfigurationIndex()
	if !i.matchesMVCCReclamationProbe(req, reclaim, before) {
		return &pb.ProbeMigrationStateResponse{}, nil
	}
	resp := &pb.ProbeMigrationStateResponse{AppliedConfigurationIndex: before, MvccHistoryReplica: replica.MVCCHistoryReplica(),
		MvccHistoryPrepareIndex: reclaim.Hold.PrepareIndex, MvccReclamationDeleteIndex: reclaim.DeleteIndex}
	if reclaim.DeleteIndex == 0 {
		if _, _, err := reclaimer.ReadMVCCHistoryReclamation(ctx, reclaim); err != nil {
			return nil, errors.WithStack(err)
		}
		resp.Ready = i.readTracker.OldestForGroup(i.migrationExportGroupID) == 0
	} else {
		ack, err := reclaimer.RecheckMVCCHistoryReclamation(ctx, reclaim, replica.MVCCHistoryReplica())
		if err != nil {
			return nil, errors.WithStack(err)
		}
		resp.Ready = true
		resp.MvccReclamationGeneration = ack.FSMGeneration[:]
	}
	resp.Ready = resp.Ready && before == i.migrationAppliedConfigurationIndex()
	return resp, nil
}

func (i *Internal) matchesMVCCReclamationProbe(req *pb.ProbeMigrationStateRequest, reclaim store.MVCCHistoryReclamation, before uint64) bool {
	return before != 0 && before == req.GetExpectedConfigurationIndex() &&
		reclaim.Hold.Source.JobID == req.GetJobId() && reclaim.Hold.Source.SourceGroupID == i.migrationExportGroupID
}
