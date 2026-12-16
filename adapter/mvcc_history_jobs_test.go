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

func TestActivatedHistoryPromotionRPCUsesLogicalOrder(t *testing.T) {
	ctx := t.Context()
	server, st, proposer, conf := activatedHistoryRPC(t)
	const job = 7
	const floor = 1 << 56
	source := store.OnlineMigrationSession{
		Version: store.OnlineMigrationVersion, Identity: historyRPCSource(job), StartIndex: 8, LastIndex: 8,
		ConfigurationIndex: conf.Index, RouteStart: []byte("a"), RouteEnd: []byte("z"),
	}
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 12, func(tx context.Context) error {
		return store.PrepareOnlineMigrationTarget(tx, st, source, conf.Index, func([]byte) bool { return false })
	}))
	source.Sealed = true
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
		return store.ReadyOnlineMigrationTarget(tx, st, source, conf.Index, 0)
	}))
	proposer.index = 13

	staged := distribution.MigrationStagedDataKey(job, []byte("a"))
	require.NoError(t, st.PutAt(ctx, staged, []byte("old"), 1, 0))
	require.NoError(t, st.DeleteAt(ctx, staged, floor))
	require.NoError(t, st.PutAt(ctx, distribution.MigrationStagedDataKey(job, []byte("a\x00")), []byte("extension"), 2, 0))
	req := &pb.PromoteStagedVersionsRequest{JobId: job, MaxVersions: 2}
	client := historyRPCClient(t, server)
	proposals := proposer.calls
	runtime := testutil.RequireType[*reclamationReplica](t, server.leader)
	runtime.ReadErr = raftengine.ErrLeadershipLost
	_, err := client.PromoteStagedVersions(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, proposals, proposer.calls)
	runtime.ReadErr = nil

	first, err := client.PromoteStagedVersions(ctx, req)
	require.NoError(t, err)
	require.False(t, first.GetDone())
	require.Equal(t, uint64(2), first.GetPromotedRows())
	require.NotEmpty(t, first.GetNextCursor())
	retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
	hold, _, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, source.Identity, hold.Source)
	require.EqualValues(t, 1, hold.Floor)

	value, err := st.GetAt(ctx, []byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
	_, err = st.GetAt(ctx, []byte("a\x00"), floor)
	require.ErrorIs(t, err, store.ErrKeyNotFound)

	// The real runner starts with an empty cursor when it resumes promotion.
	require.NoError(t, promoteSplitJobTarget(ctx, client, distribution.SplitJob{JobID: job}))
	_, _, present, err = retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, present)
	value, err = st.GetAt(ctx, []byte("a\x00"), floor)
	require.NoError(t, err)
	require.Equal(t, []byte("extension"), value)

	req.Cursor = first.GetNextCursor()
	proposals = proposer.calls
	retried, err := client.PromoteStagedVersions(ctx, req)
	require.NoError(t, err)
	require.True(t, retried.GetDone())
	require.Zero(t, retried.GetPromotedRows())
	require.Equal(t, proposals, proposer.calls)
}

func TestActivatedHistoryCleanupRPCUsesConfirmedHold(t *testing.T) {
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

	first, err := cleanupSplitMigration(ctx, client, req)
	require.NoError(t, err)
	require.False(t, first.GetDone())
	require.Equal(t, uint64(1), first.GetDeletedRows())
	require.NotEmpty(t, first.GetNextCursor())
	req.Cursor = first.GetNextCursor()
	req.MaxCommitTs = 1
	_, err = cleanupSplitMigration(ctx, client, req)
	require.Equal(t, codes.Aborted, status.Code(err))
	req.MaxCommitTs = floor
	old, _, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, floor, old.Floor)
	require.Equal(t, req.JobId, old.Source.JobID)
	require.Equal(t, req.RangeStart, old.Start)
	require.Equal(t, req.RangeEnd, old.End)

	// The runner must rebind its voter barrier before this bracket can
	// rebuild the hold. The already-deleted row stays deleted.
	conf.Index = proposer.index + 1
	proposer.index = conf.Index
	runtime := testutil.RequireType[*reclamationReplica](t, server.leader)
	runtime.configuration = conf
	require.NoError(t, testutil.RequireType[raftengine.NamespaceConfigurationAware](t, proposer.fsm).
		RecordAppliedNamespaceConfiguration(conf.Index, conf.Voters))
	server.migrationProposer = historyRPCProposer{applyingMigrationProposer: proposer, conf: conf}
	_, err = cleanupSplitMigration(ctx, client, req)
	require.Equal(t, codes.Aborted, status.Code(err))
	req.ExpectedConfigurationIndex = conf.Index

	resumed, err := cleanupSplitMigration(ctx, client, req)
	require.NoError(t, err)
	require.False(t, resumed.GetDone())
	require.EqualValues(t, 1, resumed.GetDeletedRows())
	rebuilt, _, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Greater(t, rebuilt.PrepareIndex, old.PrepareIndex)
	require.Equal(t, conf.Index, rebuilt.ConfigurationIndex)
	require.NoError(t, server.releaseCompletedMigrationHistoryHold(ctx, old))
	current, _, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, rebuilt, current)

	req.Cursor = resumed.GetNextCursor()
	last, err := cleanupSplitMigration(ctx, client, req)
	require.NoError(t, err)
	require.True(t, last.GetDone())
	require.Equal(t, uint64(1), last.GetDeletedRows())
	retried, err := cleanupSplitMigration(ctx, client, req)
	require.NoError(t, err)
	require.True(t, retried.GetDone())
	require.Zero(t, retried.GetDeletedRows())
	_, _, present, err = retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, present)
	req.RangeStart, req.RangeEnd, req.Cursor = []byte("b"), []byte("c"), nil
	next, err := cleanupSplitMigration(ctx, client, req)
	require.NoError(t, err)
	require.True(t, next.GetDone())
	_, err = st.GetAt(ctx, []byte("a"), floor)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestActivatedHistoryCleanupRPCRespectsActiveRead(t *testing.T) {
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
	client := historyRPCClient(t, server)
	req := &pb.CleanupMigrationRequest{
		JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		KeyFamily: distribution.MigrationFamilyUser, RangeStart: []byte("a"), RangeEnd: []byte("b"),
		RouteStart: []byte("a"), RouteEnd: []byte("b"),
	}
	_, err := client.CleanupMigration(ctx, req)
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Zero(t, testutil.RequireType[store.RetentionController](t, st).MinRetainedTS())
	value, err := st.GetAt(ctx, []byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
	_, _, held, err := testutil.RequireType[store.MVCCHistoryRetainer](t, st).ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, held)

	pin.Release()
	reply, err := client.CleanupMigration(ctx, req)
	require.NoError(t, err)
	require.True(t, reply.GetDone())
	require.EqualValues(t, 1, reply.GetDeletedRows())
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
