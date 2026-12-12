package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestSplitV4OpenCatalogSnapshot(t *testing.T) {
	p := v4OpenFixture(t)
	d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	snapshot := distribution.CatalogSnapshot{Version: p.Job.FenceCatalogVersion, ReadTS: 31, Routes: []distribution.RouteDescriptor{p.Route}}
	_, err = validateSplitV4OpenSnapshot(snapshot, p.Job, p, v4AliasBracket, d.header)
	require.NoError(t, err)
	for name, mutate := range map[string]func(*distribution.CatalogSnapshot, *distribution.SplitJob){
		"stale fence":        func(s *distribution.CatalogSnapshot, _ *distribution.SplitJob) { s.Version++ },
		"new job checkpoint": func(_ *distribution.CatalogSnapshot, j *distribution.SplitJob) { j.FenceTS++ },
		"missing child":      func(s *distribution.CatalogSnapshot, _ *distribution.SplitJob) { s.Routes = nil },
		"duplicate child":    func(s *distribution.CatalogSnapshot, _ *distribution.SplitJob) { s.Routes = append(s.Routes, p.Route) },
		"overlapping child": func(s *distribution.CatalogSnapshot, _ *distribution.SplitJob) {
			s.Routes = append(s.Routes, distribution.RouteDescriptor{RouteID: 99, Start: []byte("h")})
		},
		"foreign staging": func(s *distribution.CatalogSnapshot, _ *distribution.SplitJob) { s.Routes[0].MigrationJobID++ },
	} {
		t.Run(name, func(t *testing.T) {
			s, j := snapshot, p.Job
			s.Routes = []distribution.RouteDescriptor{p.Route}
			mutate(&s, &j)
			got, err := validateSplitV4OpenSnapshot(s, j, p, v4AliasBracket, d.header)
			require.ErrorIs(t, err, errV4Authority)
			require.Nil(t, got)
		})
	}
}

func TestHistoryHoldConfirmationRequiresCurrentLearner(t *testing.T) {
	p := v4OpenFixture(t)
	conf := raftengine.NativeConfiguration{Index: p.SourceHold.ConfigurationIndex, Voters: []uint64{1}, Learners: []uint64{2},
		Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "voter"}, {ID: 2, Address: "learner"}}}
	for _, tc := range []struct {
		mode    string
		wantErr error
	}{
		{"confirmed", nil},
		{"withheld", store.ErrStaleMVCCHistoryHold},
		{"pending", store.ErrStaleMVCCHistoryHold},
		{"wrong floor", store.ErrStaleMVCCHistoryHold},
		{"changed configuration", kv.ErrMigrationConfigurationChanged},
		{"substituted learner", kv.ErrMigrationConfigurationChanged},
		{"old read", store.ErrStaleMVCCHistoryHold},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			r := &reclamationReplica{configuration: conf}
			i := &Internal{leader: r}
			if tc.mode == "substituted learner" {
				r.configuration.Learners = []uint64{3}
			}
			i.mvccHistoryProbe = func(_ context.Context, address string, _ *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
				resp := &pb.ProbeMigrationStateResponse{Ready: true, AppliedConfigurationIndex: conf.Index,
					MvccHistoryPrepareIndex: p.SourceHold.PrepareIndex, MvccHistoryRetainedTs: p.SourceHold.Floor, MvccHistoryReplica: 1}
				if address == "learner" {
					resp.MvccHistoryReplica = 2
					switch tc.mode {
					case "withheld":
						resp.Ready = false
					case "pending":
						resp.MvccHistoryPendingTs = 1
					case "wrong floor":
						resp.MvccHistoryRetainedTs++
					case "changed configuration":
						r.configuration.Index++
					}
				}
				return resp, nil
			}
			oldest := p.SourceHold.Floor
			if tc.mode == "old read" {
				oldest--
			}
			_, err := i.confirmMVCCHistoryFloor(t.Context(), conf, p.SourceHold, oldest)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestSplitV4OpenReadsCommittedJob(t *testing.T) {
	ctx := t.Context()
	p := v4OpenFixture(t)
	// Acquire the target hold through the same planner that serves promotion.
	target, targetStore, proposer, conf := activatedHistoryRPC(t)
	p.Job.TargetGroupID = target.migrationExportGroupID
	identity := historyRPCSource(p.Job.JobID)
	identity.SourceGroupID = p.Job.SourceGroupID
	source := store.OnlineMigrationSession{
		Version: store.OnlineMigrationVersion, Identity: identity, StartIndex: 8, LastIndex: 8,
		ConfigurationIndex: conf.Index, RouteStart: p.Route.Start, RouteEnd: p.Route.End,
	}
	applier := testutil.RequireType[store.RaftEntryApplier](t, targetStore)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 12, func(tx context.Context) error {
		return store.PrepareOnlineMigrationTarget(tx, targetStore, source, conf.Index, func([]byte) bool { return false })
	}))
	source.Sealed = true
	require.NoError(t, applier.ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
		return store.ReadyOnlineMigrationTarget(tx, targetStore, source, conf.Index, 0)
	}))
	proposer.index = 13
	cmd, hold, err := target.migrationPromoteHistoryCommand(ctx, &pb.PromoteStagedVersionsRequest{JobId: p.Job.JobID, MaxVersions: 1})
	// The planner acquires the hold before the production promotion gate.
	require.ErrorIs(t, err, store.ErrLegacyAliasMigration)
	require.Empty(t, cmd)
	p.TargetHold = hold
	p.SourceHold.Floor = hold.Floor
	p.Binding.SourceHoldID = migrationV4HoldID(p.SourceHold)
	p.Binding.TargetHoldID = migrationV4HoldID(hold)

	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	snapshot, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{p.Route})
	require.NoError(t, err)
	p.Job.FenceCatalogVersion = snapshot.Version
	p.Binding.CatalogVersion = snapshot.Version
	p.Owner.CatalogVersion = snapshot.Version
	p.Owner.Receipts[0].CatalogVersion = snapshot.Version
	require.NoError(t, catalog.CreateSplitJob(ctx, p.Job))
	d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	coord := &ownershipCatalogCoordinator{distributionCoordinatorStub: newDistributionCoordinatorStub(st, true)}
	s := NewDistributionServer(distribution.NewEngine(), catalog, WithDistributionCoordinator(coord))
	opened, err := s.validateSplitV4OpenCatalog(ctx, p, v4AliasBracket, d.header)
	require.NoError(t, err)
	require.Equal(t, p.SourceHold.Start, opened.header.RouteStart)
	require.Equal(t, p.SourceHold.End, opened.header.RouteEnd)
	require.Equal(t, p.TargetHold.Start, opened.privatePrefix)
	require.Equal(t, p.TargetHold.End, store.PrefixScanEnd(opened.privatePrefix))
	newJob := distribution.CloneSplitJob(p.Job)
	newJob.UpdatedAtMs++
	require.NoError(t, catalog.SaveSplitJob(ctx, p.Job, newJob))
	_, err = s.validateSplitV4OpenCatalog(ctx, p, v4AliasBracket, d.header)
	require.ErrorIs(t, err, errV4Authority)
	require.Equal(t, 2, coord.reads)
}

func TestHistoryHoldConfigurationMismatchBeforePrepare(t *testing.T) {
	i, st, proposer, conf := activatedHistoryRPC(t)
	index := proposer.index
	h := v4OpenFixture(t).SourceHold
	h.Source.SourceGroupID = i.migrationExportGroupID
	h.PrepareIndex, h.Floor, h.ConfigurationIndex = 0, 0, conf.Index+1
	_, err := i.confirmOrReleaseMVCCHistoryHold(t.Context(), MVCCHistoryHoldRequest{Hold: h, OldestRequiredTS: 10})
	require.ErrorIs(t, err, kv.ErrMigrationConfigurationChanged)
	require.Equal(t, index, proposer.index)
	_, _, present, err := testutil.RequireType[store.MVCCHistoryRetainer](t, st).ReadMVCCHistoryHold(t.Context())
	require.NoError(t, err)
	require.False(t, present)
}
