package kv

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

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

func TestCASConsumedVersionStaysConsumedAfterBoundedCleanup(t *testing.T) {
	dir := t.TempDir()
	backing, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backing.Close()) })
	f, ok := NewKvFSMWithHLC(backing, NewHLC()).(*kvFSM)
	require.True(t, ok)
	enableCASApplyForTest(t, f)
	key := []byte("a")
	require.NoError(t, backing.PutAt(t.Context(), key, []byte("before"), 10, 0))
	require.Nil(t, applyCASFrame(t, f, 2, casApplyRequest(15, 20, 10, "a", "first")))
	cleanup, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
		JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: key, RangeEnd: nextScanCursor(key), MaxCommitTs: 20, MaxVersions: 1,
	})
	require.NoError(t, err)
	f.SetApplyIndex(3)
	cleaned := f.Apply(cleanup)
	require.NoError(t, haltApplyOf(cleaned))
	requireCASRejection(t, cleaned, store.ErrMigrationOwnership)
	requireCASProgress(t, f, 3)
	beforeRetry, err := store.GetVersionAt(t.Context(), backing, key, 25)
	require.NoError(t, err)
	wantHead := store.VersionedValue{TS: 20, Value: []byte("first")}
	require.Equal(t, wantHead, beforeRetry)
	require.NoError(t, backing.Close())
	backing, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	f, ok = NewKvFSMWithHLC(backing, NewHLC()).(*kvFSM)
	require.True(t, ok)
	requireCASProgress(t, f, 3)
	f.SetApplyIndex(3)
	require.Nil(t, f.Apply(cleanup), "durable replay skips the decided cleanup")
	verdict := applyCASFrame(t, f, 4, casApplyRequest(25, 30, 10, "a", "second"))
	requireCASRejection(t, verdict, ErrCASMismatch)
	requireCASProgress(t, f, 4)
	afterRetry, err := store.GetVersionAt(t.Context(), backing, key, 35)
	require.NoError(t, err)
	require.Equal(t, wantHead, afterRetry)
}

func TestCoveredCleanupAgreesAcrossReplicaRetention(t *testing.T) {
	ctx := t.Context()
	key := []byte("n")
	frame, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
		JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: key, RangeEnd: nextScanCursor(key), MaxCommitTs: 20, MaxVersions: 1,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
		ExpectedSourceGroupId: 1,
	})
	require.NoError(t, err)
	var heads []store.VersionedValue
	for _, compact := range []bool{false, true} {
		st, err := store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f := &kvFSM{store: st, shardGroupID: 1}
		enableCASApplyForTest(t, f)
		require.NoError(t, st.PutAt(ctx, key, []byte("old"), 10, 0))
		require.NoError(t, st.PutAt(ctx, key, []byte("current"), 20, 0))
		if compact {
			require.NoError(t, st.Compact(ctx, 21))
		}
		physical, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
			StartKey: key, EndKey: nextScanCursor(key), MaxCommitTSInclusive: 20,
			ReadTS: math.MaxUint64, MaxVersions: 2, MaxBytes: 1 << 20,
		})
		require.NoError(t, err)
		if compact {
			require.Len(t, physical.Versions, 1, "compaction must remove the old physical row")
		} else {
			require.Len(t, physical.Versions, 2, "uncompacted replica must retain the old row")
		}
		installSourceOwnershipForTest(t, f, 0)
		cleaner, ok := st.(store.MigrationCleaner)
		require.True(t, ok)
		_, err = cleaner.CleanupVersions(ctx, store.CleanupVersionsOptions{JobID: 11, StartKey: key, EndKey: nextScanCursor(key), MaxCommitTS: 20, MaxVersions: 1})
		require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
		before, err := store.GetVersionAt(ctx, st, key, 30)
		require.NoError(t, err)
		require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("current")}, before)
		f.SetApplyIndex(12)
		require.ErrorIs(t, haltApplyOf(f.Apply(frame)), store.ErrMigrationCleanupCutover)
		requireCASProgress(t, f, 11)
		after, err := store.GetVersionAt(ctx, st, key, 30)
		require.NoError(t, err)
		require.Equal(t, before, after)
		heads = append(heads, after)
	}
	require.Equal(t, heads[0], heads[1], "a protected cleanup must preserve agreement on the visible head")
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
	frame, err := MarshalMigrationCleanupCommand(req)
	require.NoError(t, err)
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
		physical, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
			StartKey: key, EndKey: nextScanCursor(key), MaxCommitTSInclusive: 20,
			ReadTS: math.MaxUint64, MaxVersions: 2, MaxBytes: 1 << 20,
		})
		require.NoError(t, err)
		if compact {
			require.Len(t, physical.Versions, 1)
		} else {
			require.Len(t, physical.Versions, 2)
		}
		installSourceOwnershipForTest(t, f, 0)
		before, err := st.GetAt(ctx, key, 30)
		require.NoError(t, err)
		require.Equal(t, head, before)
		f.SetApplyIndex(12)
		require.Error(t, haltApplyOf(f.Apply(frame)))
		requireCASProgress(t, f, 11)
		value, err := st.GetAt(ctx, key, 30)
		require.NoError(t, err)
		require.Equal(t, head, value)
		// Build a separate historical image. New writes on the current source
		// must remain fenced even when a historical selector can be decoded.
		require.NoError(t, st.Close())
		dir = t.TempDir()
		st, err = store.NewPebbleStore(dir)
		require.NoError(t, err)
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

func TestCoveredCleanupRejectionsHaveNoRetirementOrPhysicalEffects(t *testing.T) {
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := &kvFSM{store: st, shardGroupID: 1}
	enableCASApplyForTest(t, f)
	installSourceOwnershipForTest(t, f, 0)
	key := []byte("n")
	require.NoError(t, st.PutAt(ctx, key, []byte("old"), 10, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("head"), 20, 0))
	req := &pb.CleanupMigrationRequest{
		JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: key, RangeEnd: nextScanCursor(key), MaxCommitTs: 20, MaxVersions: 1,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9, Cursor: []byte{0xff},
		ExpectedSourceGroupId: 1,
	}
	req.RouteStart, req.RouteEnd = []byte("m"), []byte("z")
	req.Ownership = installCleanupCutoverForTest(t, f)
	req.KeyFamily = 12345 // A disjoint legacy frame from an older leader.
	req.RequiresRouteKeyCheck = true
	apply := func(index uint64) any {
		frame, err := MarshalMigrationCleanupCommand(req)
		require.NoError(t, err)
		f.SetApplyIndex(index)
		result := f.Apply(frame)
		requireCASProgress(t, f, index)
		return result
	}
	requireCASRejection(t, apply(14), store.ErrMigrationRetired)
	before, err := store.GetVersionAt(ctx, st, key, 30)
	require.NoError(t, err)
	require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("head")}, before)
	req.Cursor = nil
	requireCASRejection(t, apply(15), store.ErrMigrationRetired)
	afterRetry, err := store.GetVersionAt(ctx, st, key, 30)
	require.NoError(t, err)
	require.Equal(t, before, afterRetry)
	older, err := st.GetAt(ctx, key, 10)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), older)
	require.NoError(t, st.PutAt(ctx, key, []byte("newer"), 25, 0))
	req.MaxCommitTs = 30
	frame, err := MarshalMigrationCleanupCommand(req)
	require.NoError(t, err)
	f.SetApplyIndex(16)
	require.ErrorIs(t, haltApplyOf(f.Apply(frame)), store.ErrMigrationCleanupCutover)
	requireCASProgress(t, f, 15)
	after, err := store.GetVersionAt(ctx, st, key, 40)
	require.NoError(t, err)
	require.Equal(t, store.VersionedValue{TS: 25, Value: []byte("newer")}, after)
}

func TestCleanupRejectsForgedLegacyAliasSelectors(t *testing.T) {
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := &kvFSM{store: st, shardGroupID: 1}
	enableCASApplyForTest(t, f)
	installSourceOwnershipForTest(t, f, 0)
	key := store.LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, st.PutAt(ctx, key, []byte("base"), 10, 0))
	head := store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})
	require.NoError(t, st.PutAt(ctx, key, head, 20, 0))
	prefix := []byte(store.LegacyListMetaDeltaPrefix)
	req := &pb.CleanupMigrationRequest{JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: prefix, RangeEnd: store.PrefixScanEnd(prefix), RouteStart: []byte("m"), RouteEnd: []byte("z"), MaxCommitTs: 20,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9, ExpectedSourceGroupId: 1}
	const index = 12
	for _, family := range []uint32{distribution.MigrationFamilyUser, 999, distribution.MigrationFamilyLegacyListMetaDelta} {
		req.KeyFamily = family
		require.Error(t, ValidateMigrationCleanupSelector(req))
		frame, err := MarshalMigrationCleanupCommand(req)
		require.NoError(t, err)

		f.SetApplyIndex(index)
		require.Error(t, haltApplyOf(f.Apply(frame)))
		requireCASProgress(t, f, 11)
		value, err := st.GetAt(ctx, key, 15)
		require.NoError(t, err)
		require.Equal(t, []byte("base"), value)
		value, err = st.GetAt(ctx, key, 30)
		require.NoError(t, err)
		require.Equal(t, head, value)
	}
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
			require.NoError(t, f.RecordAppliedConfiguration(12))
			req.ExpectedConfigurationIndex = 12
			frame, err := MarshalMigrationCleanupCommand(req)
			require.NoError(t, err)
			f.SetApplyIndex(13)
			require.ErrorIs(t, haltApplyOf(f.Apply(frame)), store.ErrMigrationCleanupCutover)
			value, err := store.GetVersionAt(ctx, st, key, 30)
			require.NoError(t, err)
			require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("head")}, value)
			if kind == "pebble" {
				requireCASProgress(t, f, 12)
			}
		})
	}
}
