package adapter

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type reclamationReplica struct {
	raftenginetest.StubEngine
	id            uint64
	configuration raftengine.NativeConfiguration
}

func (r *reclamationReplica) AppliedConfigurationIndex() (uint64, bool) {
	return r.configuration.Index, true
}

func (r *reclamationReplica) NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool) {
	return r.configuration, 2, true
}

func (r *reclamationReplica) MVCCHistoryReplica() uint64 { return r.id }

type reclamationReplicaFixture struct {
	st      store.MVCCStore
	fsm     raftengine.StateMachine
	runtime *reclamationReplica
	tracker *kv.ActiveTimestampTracker
	probe   *Internal
}

func setupReclamationReplica(t *testing.T, conf raftengine.NativeConfiguration, id uint64, hold store.MVCCHistoryHold) reclamationReplicaFixture {
	t.Helper()
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("hidden value"), 1, 0))
	require.NoError(t, st.DeleteAt(ctx, []byte("b"), hold.Floor))
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 8, func(tx context.Context) error {
		return testutil.RequireType[store.MVCCActivationStore](t, st).StageMVCCActivation(tx, store.MVCCActivation{
			Group: hold.Source.SourceGroupID, Index: 8, ConfigurationIndex: conf.Index, Term: 2,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2},
		})
	}))
	prepared := hold
	prepared.Floor = 0
	_, err = testutil.RequireType[store.MVCCHistoryRetainer](t, st).ApplyMVCCHistoryHold(ctx, 9, prepared, store.MVCCHistoryPrepare)
	require.NoError(t, err)
	_, err = testutil.RequireType[store.MVCCHistoryRetainer](t, st).ApplyMVCCHistoryHold(ctx, 10, hold, store.MVCCHistoryConfirm)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[store.MigrationTargetReadinessRaftWriter](t, st).ApplyTargetStagedReadinessAt(ctx, store.TargetStagedReadinessState{
		JobID: hold.Source.JobID, MigrationJobID: hold.Source.JobID, Armed: true, SourceReadFence: true, SourceWriteFence: true,
		MinWriteTSExclusive: hold.Floor, RetentionPinTS: hold.Floor, RouteStart: hold.Start, RouteEnd: hold.End,
	}, 11))
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, hold.Source.SourceGroupID),
		kv.WithMVCCActivationAuthorizer(func(context.Context, kv.MVCCActivationCommand) error { return nil }))
	runtime := &reclamationReplica{id: id, configuration: conf}
	tracker := kv.NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	return reclamationReplicaFixture{
		st: st, fsm: fsm, runtime: runtime, tracker: tracker,
		probe: NewInternalWithEngine(nil, runtime, nil, nil, WithInternalStore(st),
			WithInternalActiveTimestampTracker(tracker), WithInternalMigrationExportRouting(hold.Source.SourceGroupID, nil)),
	}
}

func TestMVCCHistoryReclamationRequiresDrainAndCurrentReplicaReceipts(t *testing.T) {
	ctx := t.Context()
	conf := raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}, Learners: []uint64{2},
		Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "voter"}, {ID: 2, Address: "learner"}}}
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{
		JobID: 4, SourceGroupID: 7, Generation: 1, Index: 8, Lineage: [32]byte{3},
	}, ConfigurationIndex: conf.Index, PrepareIndex: 9, Floor: 10, Start: []byte("b"), End: []byte("c")}
	voter := setupReclamationReplica(t, conf, 1, hold)
	learner := setupReclamationReplica(t, conf, 2, hold)
	voter.runtime.StateValue = raftengine.StateLeader
	index := uint64(11)
	voter.runtime.ProposeFunc = func(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
		index++
		var leaderResponse any
		for _, node := range []reclamationReplicaFixture{voter, learner} {
			native := testutil.RequireType[raftengine.ApplyNativeConfigurationAware](t, node.fsm)
			testutil.RequireType[raftengine.ApplyIndexAware](t, node.fsm).SetApplyIndex(index)
			native.SetApplyNativeConfiguration(conf)
			response := node.fsm.Apply(data)
			native.ClearApplyNativeConfiguration()
			if node.runtime.id == 1 {
				leaderResponse = response
			} else {
				require.Equal(t, leaderResponse, response)
			}
		}
		return &raftengine.ProposalResult{CommitIndex: index, Response: leaderResponse}, nil
	}
	voter.probe.migrationProposer = voter.runtime
	badLearnerReceipt := false
	voter.probe.mvccHistoryProbe = func(ctx context.Context, address string, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		if address == "voter" {
			return voter.probe.ProbeMigrationState(ctx, req)
		}
		resp, err := learner.probe.ProbeMigrationState(ctx, req)
		if err == nil && badLearnerReceipt && resp.GetMvccReclamationDeleteIndex() != 0 {
			resp.MvccReclamationGeneration = nil
		}
		return resp, err
	}
	reclaim := store.MVCCHistoryReclamation{Hold: hold, Key: []byte("b"), AnchorTS: hold.Floor,
		AnchorDigest: store.MVCCPromotionDigest(store.MVCCVersion{Key: []byte("b"), CommitTS: hold.Floor, Tombstone: true})}
	body, err := json.Marshal(MVCCHistoryHoldRequest{Reclamation: &reclaim})
	require.NoError(t, err)
	request := &pb.CleanupMigrationRequest{JobId: hold.Source.JobID, MvccHistoryHold: body}
	pin := learner.tracker.Pin(hold.Floor)
	_, err = voter.probe.CleanupMigration(ctx, request)
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
	require.Equal(t, uint64(11), index)
	pin.Release()

	badLearnerReceipt = true
	_, err = voter.probe.CleanupMigration(ctx, request)
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
	require.Equal(t, uint64(12), index)
	_, err = voter.st.GetAt(ctx, []byte("b"), 11)
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
	badLearnerReceipt = false
	_, err = voter.probe.CleanupMigration(ctx, request)
	require.NoError(t, err)
	require.Equal(t, uint64(13), index)
	for _, node := range []reclamationReplicaFixture{voter, learner} {
		_, err := node.st.GetAt(ctx, []byte("b"), 11)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
}
