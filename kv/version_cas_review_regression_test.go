package kv

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestCASConsumedVersionStaysConsumedAfterBoundedCleanup(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	dir := t.TempDir()
	z, err := zip.OpenReader("../internal/raftengine/etcd/testdata/physical-cleanup/before.zip")
	require.NoError(t, err)
	require.NoError(t, os.CopyFS(dir, z))
	require.NoError(t, z.Close())

	open := func() (store.MVCCStore, *kvFSM, *etcd.Engine) {
		t.Helper()
		st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
		require.NoError(t, err)
		f := newKVFSMWithHLC(st, NewHLC())
		bindCASTestGroup(f)
		e, err := etcd.Open(t.Context(), etcd.OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
			DataDir: dir, StateMachine: f})
		require.NoError(t, err)
		require.Eventually(t, func() bool { return e.VerifyLeader(t.Context()) == nil }, 10*time.Second, 10*time.Millisecond)
		return st, f, e
	}
	st, f, e := open()
	_, err = st.GetAt(t.Context(), []byte("n"), 10)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "the predecessor's last cleanup page was committed")
	plan, err := distribution.NewCatalogStore(st).BuildBootstrapPlanAt(t.Context(), 11, []distribution.Route{
		{GroupID: 1, State: distribution.RouteStateActive},
	})
	require.NoError(t, err)
	require.NoError(t, st.ApplyMutationsRaftAtFenced(t.Context(), plan.Mutations, plan.ReadKeys, 11, 12, 0))
	seedCASReaderPolicyForTest(t, f)
	propose := func(frame []byte) *raftengine.ProposalResult {
		t.Helper()
		status := e.Status()
		proof := raftengine.VersionCASProof{Term: status.Term, ConfigurationIndex: status.ConfigurationIndex}
		r, err := e.Propose(raftengine.WithVersionCASProof(t.Context(), proof), frame)
		require.NoError(t, err)
		return r
	}
	fence := propose(EncodeCommitTSFenceActivation())
	require.Nil(t, fence.Response)
	// The catalog and bootstrap policy are fixture setup. Persist them in
	// the native snapshot from which the second open can replay the CAS.
	require.Eventually(t, func() bool { return e.Status().LastSnapshotIndex >= fence.CommitIndex }, 30*time.Second, 10*time.Millisecond)
	require.Nil(t, propose(EncodeMigrationVersionIdentityActivation()).Response)
	cas := func(req *pb.Request) any {
		t.Helper()
		frame, err := marshalRaftCommand([]*pb.Request{req})
		require.NoError(t, err)
		return propose(frame).Response
	}
	require.Nil(t, cas(casApplyRequest(15, 20, 10, "o", "first")))
	page, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 7,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, KeyFamily: 1,
		RangeStart: []byte("o"), RangeEnd: []byte("p"), MaxCommitTs: 20, MaxVersions: 1})
	require.NoError(t, err)
	last := e.Status().LastLogIndex
	_, err = e.Propose(t.Context(), page)
	require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
	require.Equal(t, last, e.Status().LastLogIndex)
	require.NoError(t, e.Close())
	require.NoError(t, st.Close())
	st, _, e = open()
	defer func() { require.NoError(t, e.Close()); require.NoError(t, st.Close()) }()
	requireCASRejection(t, cas(casApplyRequest(25, 30, 10, "o", "second")), ErrCASMismatch)
	head, err := store.GetVersionAt(t.Context(), st, []byte("o"), 35)
	require.NoError(t, err)
	require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("first")}, head)
}

func TestCASReplicasAgreeAcrossSameOwnerCatalogSplit(t *testing.T) {
	request := casApplyRequest(15, 20, 10, "a", "after")
	request.ObservedRouteVersion = EncodeObservedRouteVersion(2)
	frame, err := marshalRaftCommand([]*pb.Request{request})
	require.NoError(t, err)
	for _, replica := range []string{"up_to_date", "lagging"} {
		t.Run(replica, func(t *testing.T) {
			catalog := distribution.NewEngine()
			require.NoError(t, catalog.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
				{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
			}}))
			split := distribution.CatalogSnapshot{Version: 2, Routes: []distribution.RouteDescriptor{
				{RouteID: 1, GroupID: 1, End: []byte("m"), State: distribution.RouteStateActive},
				{RouteID: 2, GroupID: 1, Start: []byte("m"), State: distribution.RouteStateActive},
			}}
			if replica == "up_to_date" {
				require.NoError(t, catalog.ApplySnapshot(split))
			}
			backing, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, backing.Close()) })
			f, policy := newCASCatalogFSM(t, backing, catalog)
			applyCASCatalogRoutes(t, f, policy, 12, 5, split)
			activateCommitTSFence(t, f)
			f.SetApplyIndex(13)
			require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
			require.NoError(t, backing.PutAt(t.Context(), []byte("a"), []byte("before"), 10, 0))
			f.SetApplyIndex(14)
			require.Nil(t, f.Apply(frame))
			requireCASProgress(t, f, 14)
			if replica == "lagging" {
				require.NoError(t, catalog.ApplySnapshot(split))
				f.SetApplyIndex(14)
				require.Nil(t, f.Apply(frame))
			}
			row, err := store.GetVersionAt(t.Context(), backing, []byte("a"), 30)
			require.NoError(t, err)
			require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("after")}, row)
		})
	}
}

func TestCoveredLegacyListCleanupAgreesAcrossReplicaRetention(t *testing.T) {
	ctx := t.Context()
	key := store.LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	baseUser := bytes.TrimPrefix(key, []byte(store.ListMetaPrefix))
	require.Equal(t, key, store.ListMetaKey(baseUser))
	old, err := store.MarshalListMeta(store.ListMeta{Head: 1, Tail: 2, Len: 1})
	require.NoError(t, err)
	head := store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})
	brackets, err := distribution.PlanCleanupBrackets([]byte("m"), []byte("z"))
	require.NoError(t, err)
	var bracket distribution.MigrationBracket
	for _, candidate := range brackets {
		if candidate.Family == distribution.MigrationFamilyLegacyListMetaDelta {
			bracket = candidate
			break
		}
	}
	require.Equal(t, distribution.MigrationFamilyLegacyListMetaDelta, bracket.Family)
	require.False(t, bracket.ContainsRoutedVersion(key, old, []byte("m"), []byte("z"), nil))
	require.True(t, bracket.ContainsRoutedVersion(key, head, []byte("m"), []byte("z"), nil))
	req := &pb.CleanupMigrationRequest{
		JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: bracket.Start, RangeEnd: bracket.End, KeyFamily: bracket.Family,
		RequiresRouteKeyCheck: bracket.RequiresRouteKeyCheck,
		RouteStart:            []byte("m"), RouteEnd: []byte("z"),
		MaxCommitTs: 20, MaxVersions: 1,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
		ExpectedSourceGroupId: 1,
	}
	for _, compact := range []bool{false, true} {
		dir := t.TempDir()
		st, err := store.NewPebbleStore(dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f := &kvFSM{store: st, shardGroupID: 1}
		enableCASApplyForTest(t, f)
		require.NoError(t, st.PutAt(ctx, key, old, 10, 0))
		require.NoError(t, st.PutAt(ctx, key, head, 20, 0))
		if compact {
			require.NoError(t, st.Compact(ctx, 21))
		}
		selector, err := encodeMigrationRetirementSelector(req)
		require.NoError(t, err)
		record := &store.VersionRetirement{ID: "historical", JobID: 11, GroupID: 1, ConfigurationIndex: 9,
			Generation: "historical", CommitCeiling: 20, StartKey: bracket.Start, EndKey: bracket.End, Selector: selector}
		api, ok := st.(store.VersionRetirementStore)
		require.True(t, ok)
		applier, ok := st.(store.RaftEntryApplier)
		require.True(t, ok)
		// Model the historical writer. Recovery below reinstalls the production compiler.
		require.NoError(t, api.ConfigureVersionRetirement(func(data []byte) (store.VersionRetirementSelector, error) {
			compiled, err := compileMigrationRetirementSelector(data)
			compiled.AuthorizeCutover = func(store.MigrationServingState, uint64, store.VersionRetirement) error { return nil }
			return compiled, err
		}))
		require.NoError(t, applier.ApplyRaftEntry(ctx, 12, func(ctx context.Context) error {
			if _, err := store.StageRaftEntryProgress(ctx, 12); err != nil {
				return err
			}
			return api.StageVersionRetirement(ctx, *record)
		}))
		assertHidden := func() {
			t.Helper()
			_, err := st.GetAt(ctx, key, 30)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		}
		assertHidden()
		// A later split of [d,m) would send base@10 without the retired
		// delta@20 that masks it. Even a fresh receiver must refuse this page.
		later, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
			StartKey: bracket.Start, EndKey: bracket.End, MaxVersions: 16, MaxCommitTSInclusive: 30,
			AcceptVersion: func(k, v []byte) bool { return bracket.ContainsRoutedVersion(k, v, []byte("d"), []byte("m"), nil) },
		})
		require.ErrorIs(t, err, store.ErrVersionRetirementUnavailable)
		require.Empty(t, later.Versions)
		require.NoError(t, st.Close())
		st, err = store.NewPebbleStore(dir)
		require.NoError(t, err)
		f = &kvFSM{store: st, shardGroupID: 1}
		require.NoError(t, f.configureVersionRetirement())
		assertHidden()
		requireLegacyAnchorSnapshot(t, st, key, record.ID)
		retirement, ok := st.(store.VersionRetirementStore)
		require.True(t, ok)
		sweep, err := retirement.ReclaimVersionRetirement(ctx, 11, record.ID)
		require.NoError(t, err)
		require.Equal(t, store.CleanupVersionsResult{Done: true}, sweep)
		assertHidden()
		if !compact {
			value, err := st.GetAt(ctx, key, 15)
			require.NoError(t, err)
			require.Equal(t, old, value, "the differently routed predecessor retains its historical visibility")
		}
		require.NoError(t, st.Compact(ctx, 25))
		assertHidden()
	}
}

func requireLegacyAnchorSnapshot(t *testing.T, source store.MVCCStore, key []byte, retirementID string) {
	t.Helper()
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, st.Restore(&payload))
	f := &kvFSM{store: st, shardGroupID: 1}
	require.NoError(t, f.configureVersionRetirement())
	retirement, ok := st.(store.VersionRetirementStore)
	require.True(t, ok)
	sweep, err := retirement.ReclaimVersionRetirement(t.Context(), 11, retirementID)
	require.NoError(t, err)
	require.Equal(t, store.CleanupVersionsResult{Done: true}, sweep)
	_, err = st.GetAt(t.Context(), key, 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func installCleanupCutoverForTest(t *testing.T, f *kvFSM) *pb.MigrationOwnershipProof {
	t.Helper()
	fence, err := MarshalTargetStagedReadinessCommand(&pb.TargetStagedReadinessRequest{
		JobId: 11, MigrationJobId: 11, Armed: true, TrackWrites: true, SourceWriteFence: true, SourceReadFence: true,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), ExpectedCutoverVersion: 2, MinWriteTsExclusive: 20, RetentionPinTs: 1,
	})
	require.NoError(t, err)
	f.SetApplyIndex(12)
	require.Nil(t, f.Apply(fence))
	proof := &pb.MigrationOwnershipProof{Generation: "0123456789abcdef0123456789abcdef", RouteId: 2, LocalGroupId: 1, OwnerGroupId: 2,
		Role: pb.MigrationOwnershipRole_MIGRATION_OWNERSHIP_ROLE_NONOWNER, CatalogVersion: 2, WriteFloorKnown: true,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), MinWriteTsExclusive: 20, DescriptorHash: bytes.Repeat([]byte{1}, 32)}
	command, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_CLEAR,
		ExpectedConfigurationIndex: 9, RequireConfigurationIndex: true, Ownership: proof})
	require.NoError(t, err)
	f.SetApplyIndex(13)
	require.IsType(t, store.CleanupVersionsResult{}, f.Apply(command))
	return proof
}

func TestCommittedCleanupDisjointUnknownFamily(t *testing.T) {
	req := &pb.CleanupMigrationRequest{JobId: 11, KeyFamily: 12345, RequiresRouteKeyCheck: true,
		RangeStart: []byte("n"), RangeEnd: []byte("o"), RouteStart: []byte("n"), RouteEnd: []byte("o")}
	require.ErrorIs(t, ValidateMigrationCleanupSelector(req), store.ErrMigrationOwnership)
	require.NoError(t, checkCommittedCleanupSelector(req))
}

func TestSourceCleanupAuthorityBeforeAndAfterOwnership(t *testing.T) {
	for _, kind := range []string{"memory", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			st := store.NewMVCCStore()
			if kind == "pebble" {
				var err error
				st, err = store.NewPebbleStore(t.TempDir())
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			f := &kvFSM{store: st, shardGroupID: 1}
			enableCASApplyForTest(t, f)
			key, end := []byte("n"), []byte("o")
			require.NoError(t, st.PutAt(ctx, key, []byte("head"), 20, 0))
			installSourceGuardForTest(t, f)
			cleaner, ok := st.(store.MigrationCleaner)
			require.True(t, ok)
			_, err := cleaner.CleanupVersions(ctx, store.CleanupVersionsOptions{JobID: 11, StartKey: key, EndKey: end, MaxCommitTS: 20, MaxVersions: 1})
			require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
			acquireSourceOwnershipForTest(t, f, 0)
			req := &pb.CleanupMigrationRequest{JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
				RangeStart: key, RangeEnd: end, MaxCommitTs: 20, MaxVersions: 1, RequireConfigurationIndex: true, ExpectedSourceGroupId: 1, ExpectedConfigurationIndex: 9}
			selector, err := encodeMigrationRetirementSelector(req)
			require.NoError(t, err)
			applier, ok := st.(store.RaftEntryApplier)
			require.True(t, ok)
			retirement, ok := st.(store.VersionRetirementStore)
			require.True(t, ok)
			err = applier.ApplyRaftEntry(ctx, 12, func(ctx context.Context) error {
				_, err := store.StageRaftEntryProgress(ctx, 12)
				if err != nil {
					return err
				}
				return retirement.StageVersionRetirement(ctx, store.VersionRetirement{ID: "new", JobID: 11, GroupID: 1, ConfigurationIndex: 9,
					Generation: "owner", CommitCeiling: 20, StartKey: key, EndKey: end, Selector: selector})
			})
			require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
			if kind == "pebble" {
				requireCASProgress(t, f, 11)
			}
		})
	}
}
