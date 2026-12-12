package adapter

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestExternalV1RestoreSelectsLogicalHistoryProposalMode(t *testing.T) {
	ctx := t.Context()
	source, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	require.NoError(t, source.PutAt(ctx, []byte("history"), []byte("value"), 10, 0))
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	destination, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	restorer := testutil.RequireType[store.ExternalSnapshotRestorer](t, destination)
	require.NoError(t, restorer.RestoreExternal(ctx, bytes.NewReader(body.Bytes())))
	internal := NewInternalWithEngine(nil, nil, nil, nil, WithInternalStore(destination))
	activation, logical, err := internal.readMVCCHistoryMode(ctx)
	require.NoError(t, err)
	require.True(t, logical)
	require.Zero(t, activation, "the new lineage must activate separately")
}

func TestActivatedHistoryPromotionRPCRejectsBeforeMutation(t *testing.T) {
	ctx := t.Context()
	server, st, proposer, _ := activatedHistoryRPC(t)
	const job = 7
	const floor = 1 << 56
	staged := distribution.MigrationStagedDataKey(job, []byte("a"))
	require.NoError(t, st.PutAt(ctx, staged, []byte("old"), 1, 0))
	require.NoError(t, st.DeleteAt(ctx, staged, floor))
	extension := distribution.MigrationStagedDataKey(job, []byte("a\x00"))
	require.NoError(t, st.PutAt(ctx, extension, []byte("extension"), 2, 0))
	req := &pb.PromoteStagedVersionsRequest{JobId: job, MaxVersions: 2}
	client := historyRPCClient(t, server)
	proposals := proposer.calls
	for range 2 {
		reply, err := client.PromoteStagedVersions(ctx, req)
		require.Nil(t, reply)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.ErrorContains(t, err, store.ErrLegacyAliasMigration.Error())
	}
	require.Equal(t, proposals, proposer.calls)
	value, err := st.GetAt(ctx, staged, 1)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
	_, err = st.GetAt(ctx, staged, floor)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	value, err = st.GetAt(ctx, extension, floor)
	require.NoError(t, err)
	require.Equal(t, []byte("extension"), value)
	_, _, held, err := testutil.RequireType[store.MVCCHistoryRetainer](t, st).ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, held)
}

func TestActivatedHistoryCleanupRPCRejectsBeforeHoldOrProgress(t *testing.T) {
	ctx := t.Context()
	server, st, proposer, conf := activatedHistoryRPC(t)
	const floor = 1 << 56
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("older"), 1, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("old"), 2, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("newer"), 3, 0))
	require.NoError(t, st.DeleteAt(ctx, []byte("a"), floor))
	req := &pb.CleanupMigrationRequest{
		JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		KeyFamily: distribution.MigrationFamilyUser, RangeStart: []byte("a"), RangeEnd: []byte("b"),
		RouteStart: []byte("a"), RouteEnd: []byte("b"), MaxVersions: 1, MaxCommitTs: floor,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: conf.Index,
	}
	testutil.RequireType[store.RetentionController](t, st).SetMinRetainedTS(floor)
	client := historyRPCClient(t, server)
	retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)

	opts := store.ExportVersionsOptions{StartKey: req.RangeStart, EndKey: req.RangeEnd, ReadTS: floor, MaxVersions: 10}
	before, err := st.ExportVersions(ctx, opts)
	require.NoError(t, err)
	require.Len(t, before.Versions, 4)
	calls := proposer.calls
	applied := testutil.RequireType[raftengine.AppliedIndexReader](t, st)
	index, present, err := applied.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	for range 2 { // Retrying the same page must hit the same admission gate.
		resp, err := cleanupSplitMigration(ctx, client, req)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.ErrorContains(t, err, store.ErrMigrationCleanupCutover.Error())
		require.Nil(t, resp)
		require.Equal(t, calls, proposer.calls)
		_, marks, held, err := retainer.ReadMVCCHistoryHold(ctx)
		require.NoError(t, err)
		require.False(t, held)
		require.Equal(t, store.MVCCHistoryWatermarks{Committed: floor}, marks)
		got, present, err := applied.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, index, got)
		after, err := st.ExportVersions(ctx, opts)
		require.NoError(t, err)
		require.Equal(t, before.Versions, after.Versions)
	}
}

func TestActivatedHistoryHoldRebindAndRelease(t *testing.T) {
	ctx := t.Context()
	server, st, proposer, conf := activatedHistoryRPC(t)
	const floor = 1 << 56
	testutil.RequireType[store.RetentionController](t, st).SetMinRetainedTS(floor)
	retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
	want := store.MVCCHistoryHold{Source: historyRPCSource(7), Start: []byte("a"), End: []byte("b")}
	old, err := server.acquireMigrationHistoryHold(ctx, want, conf.Index)
	require.NoError(t, err)
	require.EqualValues(t, floor, old.Floor)
	require.Equal(t, want.Source, old.Source)
	require.Equal(t, want.Start, old.Start)
	require.Equal(t, want.End, old.End)
	require.Equal(t, conf.Index, old.ConfigurationIndex)
	current, marks, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, old, current)
	require.Equal(t, store.MVCCHistoryWatermarks{Committed: floor}, marks)

	other := want
	other.End = []byte("c")
	_, err = server.acquireMigrationHistoryHold(ctx, other, conf.Index)
	require.ErrorIs(t, err, store.ErrStaleMVCCHistoryHold)

	conf.Index = proposer.index + 1
	proposer.index = conf.Index
	runtime := testutil.RequireType[*reclamationReplica](t, server.leader)
	runtime.configuration = conf
	require.NoError(t, testutil.RequireType[raftengine.NamespaceConfigurationAware](t, proposer.fsm).
		RecordAppliedNamespaceConfiguration(conf.Index, conf.Voters))
	server.migrationProposer = historyRPCProposer{applyingMigrationProposer: proposer, conf: conf}
	calls := proposer.calls
	_, err = server.acquireMigrationHistoryHold(ctx, want, old.ConfigurationIndex)
	require.ErrorIs(t, err, kv.ErrMigrationConfigurationChanged)
	require.Equal(t, calls, proposer.calls)

	rebuilt, err := server.acquireMigrationHistoryHold(ctx, want, conf.Index)
	require.NoError(t, err)
	require.Greater(t, rebuilt.PrepareIndex, old.PrepareIndex)
	require.Equal(t, conf.Index, rebuilt.ConfigurationIndex)
	require.Equal(t, old.Floor, rebuilt.Floor)
	require.NoError(t, server.releaseCompletedMigrationHistoryHold(ctx, old))
	current, _, present, err = retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, rebuilt, current)

	require.NoError(t, server.releaseCompletedMigrationHistoryHold(ctx, rebuilt))
	require.NoError(t, server.releaseCompletedMigrationHistoryHold(ctx, rebuilt))
	_, _, present, err = retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, present)
}

func TestActivatedHistoryHoldRespectsLearnerActiveRead(t *testing.T) {
	ctx := t.Context()
	server, st, proposer, conf := activatedHistoryRPC(t)
	leader := testutil.RequireType[*reclamationReplica](t, server.leader)
	const learner = 2
	conf.Learners = []uint64{learner}
	conf.Members = append(conf.Members, raftengine.NativeConfigurationMember{ID: learner, Address: "learner"})
	leader.configuration = conf
	server.migrationProposer = historyRPCProposer{applyingMigrationProposer: proposer, conf: conf}
	tracker := kv.NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	replica := &reclamationReplica{configuration: conf, id: learner}
	peer := NewInternalWithEngine(nil, replica, nil, nil, WithInternalStore(st),
		WithInternalActiveTimestampTracker(tracker), WithInternalMigrationExportRouting(2, nil))
	server.mvccHistoryProbe = func(ctx context.Context, address string, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		if address != "learner" {
			return server.ProbeMigrationState(ctx, req)
		}
		resp, err := peer.ProbeMigrationState(ctx, req)
		if err == nil {
			// This peer entered the preparation with a higher retained floor.
			resp.MvccHistoryRetainedTs = 10
		}
		return resp, err
	}

	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("old"), 1, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("current"), 10, 0))
	pin := tracker.Pin(1)
	defer pin.Release()
	want := store.MVCCHistoryHold{Source: historyRPCSource(7), Start: []byte("a"), End: []byte("b")}
	_, err := server.acquireMigrationHistoryHold(ctx, want, conf.Index)
	require.ErrorIs(t, err, store.ErrStaleMVCCHistoryHold)
	require.Zero(t, testutil.RequireType[store.RetentionController](t, st).MinRetainedTS())
	value, err := st.GetAt(ctx, []byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
	retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
	_, _, held, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, held)

	pin.Release()
	hold, err := server.acquireMigrationHistoryHold(ctx, want, conf.Index)
	require.NoError(t, err)
	require.EqualValues(t, 10, hold.Floor)
	current, marks, held, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, hold, current)
	require.Equal(t, store.MVCCHistoryWatermarks{Committed: 10}, marks)
	require.NoError(t, server.releaseCompletedMigrationHistoryHold(ctx, hold))
}

func historyRPCSource(job uint64) store.MigrationCaptureIdentity {
	return store.MigrationCaptureIdentity{JobID: job, SourceGroupID: 2, Generation: 1, Index: 8, Lineage: [32]byte{3}}
}

type historyRPCProposer struct {
	*applyingMigrationProposer
	conf raftengine.NativeConfiguration
}

func (p historyRPCProposer) Propose(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
	p.calls++
	p.index++
	indexed, _ := p.fsm.(raftengine.ApplyIndexAware)
	indexed.SetApplyIndex(p.index)
	native, _ := p.fsm.(raftengine.ApplyNativeConfigurationAware)
	native.SetApplyNativeConfiguration(p.conf)
	defer native.ClearApplyNativeConfiguration()
	return &raftengine.ProposalResult{CommitIndex: p.index, Response: p.fsm.Apply(data)}, nil
}

func activatedHistoryRPC(t *testing.T) (*Internal, store.MVCCStore, *applyingMigrationProposer, raftengine.NativeConfiguration) {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, 2),
		kv.WithMVCCActivationAuthorizer(func(context.Context, kv.MVCCActivationCommand) error { return nil }))
	proposer := &applyingMigrationProposer{fsm: fsm}
	voter := etcd.DeriveNodeID("voter")
	conf := raftengine.NativeConfiguration{Index: 9, Voters: []uint64{voter},
		Members: []raftengine.NativeConfigurationMember{{ID: voter, Address: "leader"}}}
	leader := &reclamationReplica{configuration: conf, id: voter,
		StubEngine: raftenginetest.StubEngine{StaticLeaderView: raftenginetest.StaticLeaderView{StateValue: raftengine.StateLeader, ReadIndex: 11}}}
	server := NewInternalWithEngine(nil, leader, nil, nil, WithInternalStore(st),
		WithInternalMigrationProposer(proposer), WithInternalMigrationExportRouting(2, nil),
		WithInternalMigrationPromoteGate(func(context.Context) error { return nil }),
		WithInternalMigrationCleanupGate(func(context.Context) error { return nil }))
	activateInternalMigrationTestNamespace(t, server, proposer)
	server.mvccHistoryProbe = func(ctx context.Context, _ string, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		return server.ProbeMigrationState(ctx, req)
	}
	server.migrationProposer = historyRPCProposer{applyingMigrationProposer: proposer, conf: conf}
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), 11, func(tx context.Context) error {
		return testutil.RequireType[store.MVCCActivationStore](t, st).StageMVCCActivation(tx, store.MVCCActivation{
			Group: 2, Index: 11, ConfigurationIndex: conf.Index, Term: 2, Lineage: [16]byte{1}, EntryDigest: [32]byte{2},
		})
	}))
	proposer.index = 11
	return server, st, proposer, conf
}

func historyRPCClient(t *testing.T, server *Internal) pb.InternalClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterInternalServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient("passthrough:///history", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return newSplitMigrationInternalClient(conn, "")
}
