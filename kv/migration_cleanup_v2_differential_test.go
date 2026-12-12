package kv

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv/internal/cleanupv2"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// These verdicts are also checked by running this file in b2ed7fdd against
// the same index-11 snapshot bytes. Only the restore entry point differs.
func TestV2UserCleanupDifferential(t *testing.T) {
	for _, tc := range []struct {
		name, frame, snapshot string
		config                uint64
		dropped               bool
		modify                func(*pb.CleanupMigrationRequest)
	}{
		{"direct", v2DirectGroupFrame, v2OwnerSnapshot, 9, true, nil},
		{"tail", v2TailFrame, v2TailSnapshot, 9, true, nil},
		{"cutover", v2DirectGroupFrame, v2CutoverSnapshot, 9, true, nil},
		{"new configuration", v2DirectGroupFrame, v2OwnerSnapshot, 12, true, nil},
		{"unrelated exclusions", v2DirectGroupFrame, v2OwnerSnapshot, 9, true, func(r *pb.CleanupMigrationRequest) { r.ExcludePrefixes = [][]byte{[]byte("x"), []byte("y")} }},
		{"excluded row", v2DirectGroupFrame, v2OwnerSnapshot, 9, false, func(r *pb.CleanupMigrationRequest) { r.ExcludePrefixes = [][]byte{[]byte("n")} }},
		{"explicit route", v2DirectGroupFrame, v2OwnerSnapshot, 9, true, func(r *pb.CleanupMigrationRequest) {
			r.RangeStart = []byte("n")
			r.RouteStart, r.RouteEnd = []byte("m"), []byte("z")
		}},
		{"routed subinterval", v2DirectGroupFrame, v2OwnerSnapshot, 9, false, func(r *pb.CleanupMigrationRequest) {
			r.RequiresRouteKeyCheck = true
			r.RouteStart, r.RouteEnd = []byte("p"), []byte("z")
		}},
		{"decoded S3 on user interval", v2DirectGroupFrame, v2OwnerSnapshot, 9, false, func(r *pb.CleanupMigrationRequest) { r.RequiresDecodedS3 = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, f := range historicalV2Replicas(t, tc.snapshot) {
				req := v2FixtureRequest(t, tc.frame)
				req.ExpectedConfigurationIndex = tc.config
				if tc.modify != nil {
					tc.modify(req)
				}
				if tc.config != 9 {
					require.NoError(t, f.RecordAppliedConfiguration(tc.config))
				}
				frame := historicalCleanupFrame(t, req)
				f.SetApplyIndex(13)
				got := f.Apply(frame)
				result, ok := got.(store.CleanupVersionsResult)
				require.Truef(t, ok, "%T: %v", got, got)
				want := store.CleanupVersionsResult{Done: true, RetirementID: fmt.Sprintf("job/11/family/1/config/%d/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2", tc.config), ScannedBytes: 28}
				if _, disk := f.store.(raftengine.AppliedIndexReader); disk {
					want.ScannedBytes = 37
				}
				if tc.dropped {
					want.DeletedRows, want.DeletedBytes = 1, 28
				}
				require.Equal(t, want, result)
				v, err := f.store.GetAt(t.Context(), []byte("n"), 30)
				if tc.dropped {
					require.ErrorIs(t, err, store.ErrKeyNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, []byte("old"), v)
				}
			}
		})
	}
}

func TestV3ReplaysHistoricalSourceGroupField(t *testing.T) {
	for _, f := range historicalV2Replicas(t, v2OwnerSnapshot) {
		f.SetApplyIndex(12)
		require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
		frame, err := hex.DecodeString(v2DirectGroupFrame)
		require.NoError(t, err)
		current := v2FixtureRequest(t, v2DirectGroupFrame)
		current.ExpectedSourceGroupId = 1
		current.ProtoReflect().SetUnknown(nil)
		modern, err := MarshalMigrationCleanupCommand(current)
		require.NoError(t, err)
		f.SetApplyIndex(13)
		require.ErrorIs(t, haltApplyOf(f.Apply(modern)), store.ErrMigrationCleanupCutover)
		f.SetApplyIndex(13)
		got := f.Apply(frame)
		result, ok := got.(store.CleanupVersionsResult)
		require.Truef(t, ok, "%T: %v", got, got)
		require.EqualValues(t, 1, result.DeletedRows)
		requireHistoricalCleanupProgress(t, f, 13, frame)
	}
}

func TestV2StaleConfigurationPrecedesSelector(t *testing.T) {
	for _, f := range historicalV2Replicas(t, v2OwnerSnapshot) {
		for i, start := range [][]byte{[]byte(store.LegacyListMetaDeltaPrefix), distribution.MigrationStagedDataScanPrefix()} {
			req := v2FixtureRequest(t, v2DirectGroupFrame)
			req.RangeStart, req.RangeEnd = start, store.PrefixScanEnd(start)
			req.ExpectedConfigurationIndex = 8
			frame := historicalCleanupFrame(t, req)
			index := uint64(13 + i)
			f.SetApplyIndex(index)
			got := f.Apply(frame)
			verdict, ok := got.(error)
			require.Truef(t, ok, "%T: %v", got, got)
			require.ErrorIs(t, verdict, ErrMigrationConfigurationChanged)
			requireHistoricalCleanupProgress(t, f, index, frame)
		}
	}
}

func requireHistoricalCleanupProgress(t *testing.T, f *kvFSM, index uint64, frame []byte) {
	t.Helper()
	if _, disk := f.store.(raftengine.AppliedIndexReader); disk {
		requireCASProgress(t, f, index)
	}
	f.SetApplyIndex(index)
	require.Nil(t, f.Apply(frame), "the index must already be applied")
}

func TestHistoricalTxnIntentCleanupDifferential(t *testing.T) {
	for _, marker := range []byte{migrationIdentityRetirementVersion, migrationIdentityAdoptionVersion} {
		t.Run(fmt.Sprintf("marker %d", marker), func(t *testing.T) {
			start, end := []byte("m"), []byte("z")
			frame := historicalCleanupFrame(t, &cleanupv2.CleanupMigrationRequest{
				JobId: 11, Mode: cleanupv2.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
				KeyFamily: distribution.MigrationFamilyTxnIntent, MaxCommitTs: 20,
				RangeStart: txnIntentPrefixBytes, RangeEnd: store.PrefixScanEnd(txnIntentPrefixBytes),
				RouteStart: start, RouteEnd: end, RequiresRouteKeyCheck: true,
				RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9, ExpectedSourceGroupId: 1,
			})
			for _, f := range historicalV2Replicas(t, v2OwnerSnapshot) {
				if marker == migrationIdentityAdoptionVersion {
					f.SetApplyIndex(12)
					require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
				}
				inside, outside := txnIntentKey([]byte("n")), txnIntentKey([]byte("a"))
				for _, key := range [][]byte{inside, outside} {
					require.NoError(t, f.store.PutAt(t.Context(), key, []byte("intent"), 10, 0))
				}
				req := v2FixtureRequest(t, hex.EncodeToString(frame))
				require.ErrorIs(t, CheckMigrationCleanupAuthority(t.Context(), f.store, 1, req), store.ErrMigrationCleanupCutover)
				f.SetApplyIndex(13)
				got := f.Apply(frame)
				result, ok := got.(store.CleanupVersionsResult)
				require.Truef(t, ok, "%T: %v", got, got)
				require.True(t, result.Done)
				require.EqualValues(t, 1, result.DeletedRows)
				require.Equal(t, "job/11/family/2/config/9/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2", result.RetirementID)
				_, err := f.store.GetAt(t.Context(), inside, 30)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
				value, err := f.store.GetAt(t.Context(), outside, 30)
				require.NoError(t, err)
				require.Equal(t, []byte("intent"), value)
				requireHistoricalCleanupProgress(t, f, 13, frame)
			}
		})
	}
}

func historicalCleanupFrame(t *testing.T, req proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(req)
	require.NoError(t, err)
	return prependByte(raftEncodeMigrationCleanup, data)
}

func TestHistoricalCleanupRouteProofPhysicalScope(t *testing.T) {
	for _, f := range historicalV2Replicas(t, v2OwnerSnapshot) {
		req := &cleanupv2.CleanupMigrationRequest{
			JobId: 11, Mode: cleanupv2.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
			KeyFamily: distribution.MigrationFamilyUser, MaxCommitTs: 20,
			RangeStart: []byte("m"), RangeEnd: []byte("z"), RouteStart: []byte("p"), RouteEnd: []byte("z"),
			RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9, ExpectedSourceGroupId: 1,
		}
		// The historical CAS coverage check succeeds, and the direct matcher
		// would delete n, which lies outside the declared route.
		frame := historicalCleanupFrame(t, req)
		current := v2FixtureRequest(t, hex.EncodeToString(frame))
		require.NoError(t, verifyMigrationVersionCleanupCoverage(t.Context(), f.store, current))
		require.True(t, migrationCleanupOptionsFromProto(current, 12).AcceptVersion([]byte("n"), []byte("old")))
		view, err := readMigrationServingState(t.Context(), f.store)
		require.NoError(t, err)
		require.Len(t, view.Ownership, 1)
		other := view.Ownership[0]
		other.JobID, other.RouteEnd = 12, req.RouteStart
		view.Ownership[0].RouteStart = req.RouteStart
		view.Ownership = append(view.Ownership, other)
		require.True(t, migrationVersionCleanupCovered(view, req.RangeStart, req.RangeEnd))
		_, err = retirementGenerationFromView(view, 1, current, historicalRetirement)
		require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
		f.SetApplyIndex(12)
		require.ErrorIs(t, haltApplyOf(f.Apply(frame)), store.ErrMigrationCleanupCutover)
		if _, disk := f.store.(raftengine.AppliedIndexReader); disk {
			requireCASProgress(t, f, 11)
		}
		value, err := f.store.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("old"), value)

		// At the same index, the same interval is safe with the route filter.
		req.RequiresRouteKeyCheck = true
		frame = historicalCleanupFrame(t, req)
		f.SetApplyIndex(12)
		got := f.Apply(frame)
		result, ok := got.(store.CleanupVersionsResult)
		require.Truef(t, ok, "%T: %v", got, got)
		require.Zero(t, result.DeletedRows)
		value, err = f.store.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("old"), value)
		requireHistoricalCleanupProgress(t, f, 12, frame)
	}
}

func TestHistoricalRetirementSelectorRestoreDifferential(t *testing.T) {
	ctx := t.Context()
	source := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	f := newKVFSMWithHLC(source, NewHLC(), WithRouteHistory(nil, 1))
	start, end := []byte(store.LegacyListMetaDeltaPrefix), []byte("!m")
	selector := &pb.CleanupMigrationRequest{
		KeyFamily: distribution.MigrationFamilyUser, RangeStart: start, RangeEnd: end,
		RouteStart: start, RouteEnd: end, ExcludeKnownInternal: true, RequiresRouteKeyCheck: true,
	}
	require.NoError(t, ValidateMigrationCleanupSelector(selector))
	excluded, retired := []byte("!lst|y"), []byte("!lst|z")
	selector.ExcludePrefixes = [][]byte{excluded}
	require.ErrorIs(t, ValidateMigrationCleanupSelector(selector), store.ErrMigrationOwnership)
	wire, err := encodeRetirementSelector(selector, historicalRetirementSelectorVersion)
	require.NoError(t, err)
	alias := store.LegacyListMetaDeltaKey([]byte("x"), 10, 0)
	for _, key := range [][]byte{alias, excluded, retired} {
		require.NoError(t, source.PutAt(ctx, key, []byte("old"), 10, 0))
	}
	api, ok := source.(store.VersionRetirementStore)
	require.True(t, ok)
	// Model the historical writer's compiler, which installed the matcher
	// without checking the current bracket plan or cutover authority.
	require.NoError(t, api.ConfigureVersionRetirement(func(data []byte) (store.VersionRetirementSelector, error) {
		req, err := decodeMigrationRetirementSelector(data)
		if err != nil {
			return store.VersionRetirementSelector{}, err
		}
		return store.VersionRetirementSelector{
			Match:            migrationCleanupOptionsFromProto(req, 0).AcceptVersion,
			AuthorizeCutover: func(store.MigrationServingState, uint64, store.VersionRetirement) error { return nil },
		}, nil
	}))
	applier, ok := source.(store.RaftEntryApplier)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 12, func(ctx context.Context) error {
		return api.StageVersionRetirement(ctx, store.VersionRetirement{
			ID: "historical-user-selector", JobID: 11, GroupID: 1, ConfigurationIndex: 9,
			Generation: "historical", CommitCeiling: 20, StartKey: start, EndKey: end, Selector: wire,
		})
	}))
	assertVisibility := func(st store.MVCCStore) {
		t.Helper()
		_, err := st.GetAt(ctx, retired, 30)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		for _, key := range [][]byte{alias, excluded} {
			value, err := st.GetAt(ctx, key, 30)
			require.NoError(t, err)
			require.Equal(t, []byte("old"), value)
		}
	}
	assertVisibility(source)
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snapshot.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())

	dir := t.TempDir()
	disk, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	memory := store.NewMVCCStore()
	for _, target := range []store.MVCCStore{memory, disk} {
		targetFSM := newKVFSMWithHLC(target, NewHLC(), WithRouteHistory(nil, 1))
		require.NoError(t, targetFSM.Restore(bytes.NewReader(image.Bytes())))
		assertVisibility(target)
		require.NoError(t, target.Close())
	}
	reopened, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	reopenedFSM := newKVFSMWithHLC(reopened, NewHLC(), WithRouteHistory(nil, 1))
	require.NoError(t, reopenedFSM.VersionRetirementReady())
	assertVisibility(reopened)
}

func v2FixtureRequest(t *testing.T, frame string) *pb.CleanupMigrationRequest {
	t.Helper()
	data, err := hex.DecodeString(frame)
	require.NoError(t, err)
	req := &pb.CleanupMigrationRequest{}
	require.NoError(t, proto.Unmarshal(data[1:], req))
	return req
}

func TestV2OnlineCleanupDifferential(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		seal, readFence, proof bool
	}{
		{"sealed and fenced", true, true, true}, {"unsealed", false, true, true}, {"missing read fence", true, false, true}, {"missing proof", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, f := range historicalV2Replicas(t, v2CutoverSnapshot) {
				if !store.OnlineMigrationSupported(f.store) {
					continue
				}
				req := v2FixtureRequest(t, v2DirectGroupFrame)
				req.RouteStart, req.RouteEnd = req.RangeStart, req.RangeEnd
				req.RequiresRouteKeyCheck, req.ExcludeKnownInternal = true, true
				req.MaxCommitTs = 21
				generation := "0123456789abcdef0123456789abcdef"
				if tc.proof {
					req.Ownership = &pb.MigrationOwnershipProof{Generation: generation, LocalGroupId: 1, OwnerGroupId: 2, CatalogVersion: 2, RouteId: 2, RouteStart: req.RouteStart, RouteEnd: req.RouteEnd, WriteFloorKnown: true, MinWriteTsExclusive: 21, DescriptorHash: bytes.Repeat([]byte{1}, 32), Role: pb.MigrationOwnershipRole_MIGRATION_OWNERSHIP_ROLE_NONOWNER}
				}
				session := onlineRegressionSession()
				session.Identity.JobID, session.Identity.Index, session.StartIndex, session.LastIndex = 11, 12, 12, 12
				session.Identity.Lineage, session.OwnershipGeneration = store.OnlineMigrationLineage(generation), generation
				entry, ok := f.store.(store.RaftEntryApplier)
				require.True(t, ok)
				writer, ok := f.store.(store.MigrationTargetReadinessRaftWriter)
				require.True(t, ok)
				require.NoError(t, entry.ApplyRaftEntry(t.Context(), 12, func(ctx context.Context) error {
					if err := store.StartOnlineMigrationSession(ctx, f.store, session); err != nil {
						return err
					}
					return writer.ApplyTargetStagedReadinessAt(ctx, store.TargetStagedReadinessState{JobID: 11, MigrationJobID: 11, Armed: true, TrackWrites: true, SourceReadFence: tc.readFence, SourceWriteFence: true, ExpectedCutoverVersion: 2, RetentionPinTS: 1, MinWriteTSExclusive: 21, RouteStart: req.RouteStart, RouteEnd: req.RouteEnd}, 12)
				}))
				if tc.seal {
					require.NoError(t, entry.ApplyRaftEntry(t.Context(), 13, func(ctx context.Context) error {
						_, err := store.SealOnlineMigrationSession(ctx, f.store, 11, 9)
						return err
					}))
				}
				data := historicalCleanupFrame(t, req)
				f.SetApplyIndex(14)
				got := f.Apply(data)
				if tc.seal && tc.proof && tc.readFence {
					require.Equal(t, store.CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: 28, ScannedBytes: 37, RetirementID: "job/11/family/1/config/9/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2"}, got)
				} else {
					requireCASRejection(t, got, store.ErrVersionRetirementUnavailable)
					v, err := f.store.GetAt(t.Context(), []byte("n"), 30)
					require.NoError(t, err)
					require.Equal(t, []byte("old"), v)
				}
				requireCASProgress(t, f, 14)
			}
		})
	}
}

type historicalCleanupFixture struct {
	name, base, paged, adopted, walImage string
	preAdoptionJob                       uint64
	tailTS                               byte
	adoptedEpochs                        []uint64
}

func TestHistoricalCleanupSnapshotAndWALSuffix(t *testing.T) {
	for _, tc := range []historicalCleanupFixture{
		{"owner with another job's lineage", v2OwnerBase, v2OwnerPaged, v2OwnerAdoptedImage, v2OwnerWAL, 12, 11, []uint64{2, 0}},
		{"NONOWNER above write floor", v2NonownerBase, v2NonownerPaged, v2NonownerAdoptedImage, v2NonownerWAL, 11, 100, []uint64{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "wal")
			require.NoError(t, os.Mkdir(dir, 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "0000000000000000-0000000000000000.wal"), oldCleanupFixtureBytes(t, tc.walImage), 0600))
			oracle := restoreOldCleanupFixture(t, tc.adopted, 16, false)
			wantMetadata := oldCleanupRetirements(t, oracle)
			for _, cut := range []struct {
				index uint64
				image string
			}{{11, tc.base}, {12, tc.paged}, {16, tc.adopted}} {
				t.Run(fmt.Sprint(cut.index), func(t *testing.T) {
					replayOldCleanupWALSuffix(t, tc, dir, cut.image, cut.index, wantMetadata)
				})
			}
		})
	}
}

func replayOldCleanupWALSuffix(t *testing.T, tc historicalCleanupFixture, dir, image string, index uint64, wantMetadata []byte) {
	t.Helper()
	marker := &walpb.Snapshot{Index: proto.Uint64(index), Term: proto.Uint64(1), ConfState: &raftpb.ConfState{Voters: []uint64{1}}}
	reader, err := wal.OpenForRead(zap.NewNop(), dir, marker)
	require.NoError(t, err)
	// ReadAll closes the file handles opened by OpenForRead.
	_, hardState, entries, err := reader.ReadAll()
	require.NoError(t, err)
	require.EqualValues(t, 17, hardState.GetCommit())
	require.Len(t, entries, int(hardState.GetCommit()-index))
	for _, disk := range []bool{false, true} {
		f := restoreOldCleanupFixture(t, image, index, disk)
		if index == 11 {
			value, err := f.store.GetAt(t.Context(), []byte("o"), uint64(tc.tailTS))
			require.NoError(t, err)
			require.Equal(t, []byte("tail"), value)
		} else {
			requireHistoricalCleanupHidden(t, f, tc.tailTS)
		}
		for _, entry := range entries {
			replayOldCleanupFixtureEntry(t, f, entry, tc.preAdoptionJob, tc.tailTS)
			if entry.GetIndex() == 12 {
				requireHistoricalCleanupHidden(t, f, tc.tailTS)
			}
			if disk {
				requireCASProgress(t, f, entry.GetIndex())
			}
		}
		requireHistoricalCleanupHidden(t, f, tc.tailTS)
		metadata := oldCleanupRetirements(t, f)
		require.Equal(t, wantMetadata, metadata)
		var records []store.VersionRetirement
		require.NoError(t, json.Unmarshal(metadata, &records))
		var epochs []uint64
		for _, record := range records {
			require.Equal(t, historicalRetirementSelectorVersion, record.Selector[0])
			epochs = append(epochs, record.Epoch)
		}
		require.Equal(t, tc.adoptedEpochs, epochs)
	}
}

func replayOldCleanupFixtureEntry(t *testing.T, f *kvFSM, entry *raftpb.Entry, preAdoptionJob uint64, tailTS byte) {
	t.Helper()
	index := entry.GetIndex()
	f.SetApplyIndex(index)
	if index == 12 || index == 16 {
		req, err := decodeHistoricalCleanup(entry.GetData()[1:])
		require.NoError(t, err)
		require.ErrorIs(t, CheckMigrationCleanupAuthority(t.Context(), f.store, 1, req), store.ErrMigrationCleanupCutover)
		current, err := MarshalMigrationCleanupCommand(req)
		require.NoError(t, err)
		require.ErrorIs(t, haltApplyOf(f.Apply(current)), store.ErrMigrationCleanupCutover)
		f.SetApplyIndex(index)
	}
	got := f.Apply(entry.GetData())
	switch index {
	case 14:
		require.Nil(t, got)
		return
	case 15:
		verdict, ok := got.(error)
		require.Truef(t, ok, "%T: %v", got, got)
		require.ErrorIs(t, verdict, store.ErrMigrationOwnership)
		return
	}
	result, ok := got.(store.CleanupVersionsResult)
	require.Truef(t, ok, "%T: %v", got, got)
	job := uint64(11)
	if index <= 13 {
		job = preAdoptionJob
	}
	require.Equal(t, fmt.Sprintf("job/%d/family/1/config/9/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2", job), result.RetirementID)
	requireOldCleanupFixturePage(t, index, tailTS, result)
}

func requireOldCleanupFixturePage(t *testing.T, index uint64, tailTS byte, result store.CleanupVersionsResult) {
	t.Helper()
	switch {
	case index == 12:
		require.False(t, result.Done)
		require.EqualValues(t, 1, result.DeletedRows)
		require.EqualValues(t, 28, result.DeletedBytes)
		require.Equal(t, []byte{1, 'n', 10, 0}, result.NextCursor)
	case index == 13:
		require.False(t, result.Done)
		require.EqualValues(t, 1, result.DeletedRows)
		require.EqualValues(t, 29, result.DeletedBytes)
		require.Equal(t, []byte{1, 'o', tailTS, 0}, result.NextCursor)
	case index == 16 && tailTS == 100:
		require.False(t, result.Done)
		require.EqualValues(t, 1, result.DeletedRows)
		require.Equal(t, []byte{1, 'o', 11, 0}, result.NextCursor)
	default:
		require.True(t, result.Done)
		require.Zero(t, result.DeletedRows)
	}
}

func restoreOldCleanupFixture(t *testing.T, image string, index uint64, disk bool) *kvFSM {
	t.Helper()
	var st store.MVCCStore
	if disk {
		var err error
		st, err = store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
	} else {
		st = store.NewMVCCStore()
	}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	bindCASTestGroup(f)
	require.NoError(t, f.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(oldCleanupFixtureBytes(t, image)), index, nil))
	require.NoError(t, f.VersionRetirementReady())
	return f
}

func oldCleanupFixtureBytes(t *testing.T, image string) []byte {
	t.Helper()
	reader, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(image)))
	require.NoError(t, err)
	raw, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	return raw
}

func oldCleanupRetirements(t *testing.T, f *kvFSM) []byte {
	t.Helper()
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	raw, err := metadata.ReadRaftControlMetadata(t.Context(), []byte("version-retirement/v1"))
	require.NoError(t, err)
	return raw
}

func requireHistoricalCleanupHidden(t *testing.T, f *kvFSM, readTS byte) {
	t.Helper()
	for _, key := range []string{"n", "o"} {
		_, err := f.store.GetAt(t.Context(), []byte(key), uint64(readTS))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
}

// b2ed7fdd emitted these FSM snapshots and etcd WAL segments. The cuts
// are before cleanup (11), after its first page (12), and after adoption (16).
// The WAL contains the original cleanup, cursor, adoption and retry frames.
const (
	v2OwnerBase = "H4sIAAAAAAAA/6RUv08UQRSeA2P4WUvsfI3NEndP/MEkFLCcgAcBOXImEkKG3cc6YZnZzM7CGbjOxlBaGkNjYq+1iaWNjX+JjdZm" +
		"92aOvc0ZTXhzk/feN29uvvnm3TWa7Z3Vdd8jxhrN9kbb9+tjhJDvu5+OJu2CsRHja0Mja1fIkglru2ewggIV01wKoOB69ftzDx4+" +
		"ejzPDoIQD6s5OPBUHqwtA/U8B9ZlwOIVJbOkQBzYPBWoyoDPNItl1EaVFgfUHfClOORR1jtyTYTYATrvwGKSxBxDA+TfvsHFc8U1" +
		"7rQanSDOUn6CQOueA9sy09jSTGmgcPBsYQEM1hAhUMDIIDEWpFqaRRgCPWRxiqYy51t3YIspFLqPuA4sYxoonmipVln6EigsRmv+" +
		"f87iVAyQJzoFunsGm0lf2WtqUbnD9Vh29xwolH0SS6maQp4KoFpl6EBLZirAHcWCI1R9pp5dqBLr7s3Znqo0EhTiap6nKVCRxXFZ" +
		"nDzvTlb68rbxW/euenbAaj9N0Gi2l7Zc1zObv/6tfmQwHzZqpVn+uQz1VZBU8txPCBmiR+dd1x018D/Hh9Fb3z7+qo1+ef/7x/i7" +
		"y8vtF2+mZ6Y/v52Ci4uZm1OvrTLHPOopPHvSe5tZHqLQXL+yDEbumuCO7ojzY9TsvL9pPyi32z7PX7HMfMDGbND7jNsCYYMJ4/vD" +
		"3lbGoa2RNqj+YZEbhBBCCNGMx38GAG3EzRnuBAAA"
	v2OwnerPaged = "H4sIAAAAAAAA/6xUz277RBB2WoRaaI+Iihtz4eLK3nXSxJZ6aNzQhrRqaaogUUXV2p6EBWc32mz6R21uXFCPHBHqBYkH4IyExIUz" +
		"4kG4wBnZWadJFARSf5NYM/N5kpn9dmYarc7l8UlILCONVue0E4Z0w7KsX7t/yHeLF0bWjC6ttAp5QerGLF09wBEKVExzKSAAl1Cv" +
		"XNmr1nwWxQn2ln2w4RMZNQ8hIMSGExmz9EjJ8TBHbDi7FajmgZBplsp+B9UoT0BtCKXo8f54mrIpEryDwLfhYDhMOSYGyP79lIvP" +
		"FNd42W7cxel4xG8QAkpsuJBjjW3NlIYAok/398FgDZFAANg3SIp5UW3N+phA0GPpCE1kVi+14ZwpFHqGuDYc4ihWfKilOmajLyCA" +
		"g34z/J9PnhVj5EM9guDqAc6GM2ZfycXSGV5X5aRrQ87sx6mUqiXkrYBAqzHa0JZjFeOlYvFXqGaVkuLFcmGTbrnoqaVGgpxczTN3" +
		"BIEYp+k8OZk/2TK/XTf6A6PPnZeeXZDSn8ZotDr1c9clpql/+bf4tUV/1ac098yPy0q9DFpLfqbfETJBEviu6xYH+0/5Yf393378" +
		"q7T+8/d//7753fPzxeffbO9s//TtFjw97by99XXBzID3pwzv3kzvZpcnKDTX90UFa+8ZowhQqLnCAQrt3BBiwq4eIJsA+FJGDqFO" +
		"jw14eu8QJ85n0/EdD2uMRRVSrVaSCvU84nnE7/l+r+xFmFT3yjUWV2NKK5WEVsvoJ4TGNPL2Ir+KNdqjc3uC2rCwEVa3/ELzvIHs" +
		"oRwMuA6Rp1z0IaCuDfnGaOH9y9JoiGTqm5XRxhRjLVU2UBeyHrWbdUwP6jDpfmRY/VDficcBavY4u4rreP5E1zybjeI2Cj2TjcKY" +
		"fjeLAFkYy5vdesuyLMuyLM14+s8AJIz2rhcGAAA="
	v2OwnerAdoptedImage = "H4sIAAAAAAAA/9RUQW/jVBB2WoTockFCXLgAc+Hilf2ek6a2tIfGG7ohW21pqnCoqtWzPc4+1nnPennJtmrzD5CQuPET4AcA4oSE" +
		"xP/gF4C4RQiE7DyniQkCqXDYiayZ+TwvM+/zzHT7w7NHj0NiGen2h8fDMKR7lmXdWxz/9nr1wsiO0Y2tViW3SMeYjfNrOEKBimku" +
		"BQTgEuo1W/vtA59FcYJp3QcbPpRR7yEEhNjwWMYsO1JympeIDU9eCFTrQMg0y+RoiGpSJqA2hFKkfDRdpuyJBC8h8G04zPOMY2KA" +
		"4t+PufhYcY1ng+5lnE0nfIYQUGLDqZxqHGimNAQQffTgARisKxIIAEcGybAsaqDZCBMIUpZN0EQW9VIbTphCoVeIa8NDnMSK51qq" +
		"R2zyDAI4HPXCf/mUWTFGnusJBOfX8CRfMXtHLmp3uFuV8wsbSmY/yKRUfSFfCAi0mqINAzlVMZ4pFj9HtaqUVC/qhc0vmlVP1RoJ" +
		"SnI1L9wJBGKaZevkFP78DXP2FaPfNvrEue3ZDWn8Yoxuf9g5cd1iPnYty/r+7+J3Nv1tv8basz4uW3UdtGp+oe8JmSAJfNd1dw38" +
		"j/KV+PLm9I9vP//m6NOvf/9utlgsfnXTn1/t/9T44bN3fvzi3YqZMR8tGb4/W36b+zxBobm+qirYfdMYVQBLZF6ccGZkr1btzlu1" +
		"WIWaKxyj0M6MPDfknV9DMS3wiYwcQpyUjXl25RAnLufY8R0PDxiLWqTdbiUt6nnE84if+n7a9CJM2vvNAxa3Y0pbrYS2m+gnhMY0" +
		"8vYjv40HNKWbO2Vje2wfj41G+w+yh3I85jpEnnExgoC6NpTbpY9XtwumK5Klb9bLADOMtVTF8J3KTjTodTA77IAN3VzGzyCgc3ud" +
		"Ofr/MkdffubmF++bfnxPX4qbMWp2s2r4p/H6jZ7y4kqNWj//RV6rDMuyLMva+3MAHScmq1cHAAA="
	v2OwnerWAL = "H4sIAAAAAAAA/+yRvUoDQRDHZ+5uwyT34UQUjqnCFRapUvoKCoKVb6EPYKfGr0IiCDYJKKgoVoKdjfgACrGwsrCxUMFGsRKU3VO5" +
		"2Jy9sz/YZWb2B392A3CrTQHbE35qzOskrxfJ8O5pt0MSENjJsO0CrJDhnfWzw0SIQkbxCG0boPk99/i4/3HpS4MxjTKJKWIUnM1w" +
		"vjUyjtO4htVNxBP88lpuByCPX58eXlDGGNM4axS8ZoBzNfhljzoLlsjjzvlGL5aQMU0yU5mamfAH8+xvHWzHLs9QeZ6Cd3900TbO" +
		"Y+uFf/Uer26eq86rl3uce0A+9976yzWpEFqzbpsAq2T4tns9KURR8bmL//G+cLeHQsQDFxRFURRFURRFUZR/zecASexO5AAQAAA="
	v2NonownerBase = "H4sIAAAAAAAA/6RUz2sTTxRP2i9f2tqeLd58Fy9b3I31RwZ6iGlsY1oamxDBUspk92UdnM4ss7NtpM1NEOnRo2gvgnj2LHj07F/i" +
		"RcGbbDKzTZaIQt/s8N77zJudN5/3dmuNTntzq+oVjNQane1OtVqaKxQKv15+fBfYBSMzRhenWlYukIoxi3snsIECFdVMCiDgeqVb" +
		"q7fv3L1Xpl0/wF7eBwceym59HYjnObAlfco3lEyiIeLAzrFAlQElB6pUUy7DDqp4eEAKSdFjYTI6si4C7AMpO1CJIs4wMED69m0m" +
		"Hiumsd2q9X2exOwIgZQ8B3ZlorGlqdJAoPtobQ0MVhMBEMDQIDyNd6ClaYgBkB7lMZpIk16TKhQ6Q1wH1jH2FYu0VJs0fgoEKmG9" +
		"+o9zeCr6yCIdA9k7gZ0oY/aSXOTucLksB/sODJl9wKVUDSGPBRCtEnSgJRPlY1tR/xmqLFPXLkwm5g72V21L5foIHGhSpVnqxkBE" +
		"wvk4N6k/uJJry2tGN29etOyEFL8bo9bo3G+6rmc2f/lT/MykP20Ux+b41zJV58FCzk/1gpABeqTsuu6sgf863s9e/frhR3H289uf" +
		"3+bfnJ/vPnm1tLz06fUinJ0t/7/4wjJzyMIRwytHo9KssACFZvq5zWDmhjGu6744PURNT7NNB/54tx2wtIjjmU/InDVGz7wNENZY" +
		"MDob9raSBzZG2gLYUmfyn9GaMp7/mU0s/h4A086RKAoFAAA="
	v2NonownerPaged = "H4sIAAAAAAAA/6xUT2/TShBP2qen9r32iKi4MRcuruy1kya21EOShjakVUNTBYmqKmt7Ehac3Wiz6R+1uXEAeuSIUC9IfADOSBw5" +
		"80m4AFfkZJ0mUSuQyjjWzPx24p2d/c2Uq43djc0SSWkpVxtbjVLJnkulUj+fvHwdJgtaZrROX2klcokUtJneO4V15CipYoKDBxax" +
		"nUx2JZd3qR+E2Jz2wYAHwq+sgUeIAZsioNG6FL3OADFg+4ijHAG2ASWqaCRaDZTdwQYxJHiTtXrDLSs8xGPwXAMKnU7EMNRA/PUt" +
		"xh9JpnC3Xj4Ool6XHSJ4NjFgR/QU1hWVCjzwH66ugsbKPAQPsKWRKI43oK5oC0PwmjTqoo7U6dWoRK5GiGXAGnYDyTpKyA3afQoe" +
		"FFqV0h++g10xQNZRXfD2TmG7M6rsDWsxdYabZdnfN2BQ2fuRELLKxREHT8keGlAXPRngrqTBc5SjTK1kYTIxq7+fSSg1xSMwoEal" +
		"YrHbBY/3omi8NrHfX9D/ndX6jtY185KyE5L+po1ytVGsWRbRnP58XfzMpH/Vkx57x7vlSj0Npqb8WP/HRYjEcy3LSg72W3k/e/vL" +
		"h+/p2U/vfnydf3txsfP41eLS4sc3C3B+vvTvwoukMm3WGlZ4+XB4NcssRK6YOkkymLmljSRAomIS28iVeUhsHbZ3CnEDwDPhm4SY" +
		"Tdpm0YlJzGDQmqZrOpin1M+SXC4bZm3HIY5D3KbrNjOOj2FuJZOnQS6w7Ww2tHMZdENiB7bvrPhuDvN2054cE+MT4hrGT5DnL+xe" +
		"Eu02UyVkEeMt8IgVUzieGFU8uRwaZR4OfT0y6hhhoISMG2pHFP16pYhRoQj9/Xu6rHfVMT9ro6Jno7s4CMaPdMDiMyXXkeiRzCXG" +
		"8DefBIiEqv9rPXr+0VpRFk2P/YnFXwMARySFsTQGAAA="
	v2NonownerAdoptedImage = "H4sIAAAAAAAA/6xUUWvbSBCWk+O43NPBcS/3cnfzci8K0kp2bAnyYDu+xOeEuHFwH0IIK2nkbivvmvXaSUj8DwqFPrU/of0BbelT" +
		"odD/Ueh7S9/y0FJkrxzbTWghHbHMzLezmtnZmak12vtb21ViaKo12jvtatVZMQzj0btKO8o2NC1pnrtSyugSKWsxd3AGm8hRUsUE" +
		"Bx9s4rj5wlqx5NEgjDBe1MGE/0VQ3wCfEBO2RUiTTSkGvTFiwu4xRzkFHBOqVNFEdNoo+2MHKSR4zDqDics6j/AEfM+Ecq+XMIw0" +
		"kP59h/Hbkincb9VOwmTQZ0ME3yEm7ImBwpaiUoEPwa31ddBYjUfgA3Y0kqT2JrQU7WAEfkyTPmpLHV6TSuRqitgmbGA/lKynhNyi" +
		"/TvgQ7lTr37nGnvFEFlP9cE/OIPd3jSzN8zFwh1uFuXo0IRxZv9LhJANLo45+EoO0ISWGMgQ9yUN76GcRmpnG/OB2aPDfFZSC3UE" +
		"JjSpVCxV++DzQZLM5ibVR7/psz9p/qfmTeuyZOco90ELtUa70rTttD2WDcN4dZ390rx+1ZebWbPdciVfBI0FPeW/chEh8T3btpc1" +
		"/E16yp+c731+8fD55v1nn14OLy4uPtrx+58bb3OvH/z15vHfWWa6rDPJ8Opw8jSrLEKumDrNIlj+XQuZAY1ELz1hDcnKYrR/LNhK" +
		"VExiF7myhsTRZgdnkDYL3BWBRYgV0y5LTi1iheM2tjzLxRKlQYEUi4Wo4LgucV3ixZ4X590Ao+JavkTDYug4hULkFPPoRcQJncBd" +
		"C7wilpzYmR8ps9Pkmu6YK7Qf4L0qul2mqsgSxjvgEzst93S6NPD0csDUeDTR9XhpYYKhEjJtvj1RCVr1CiblCowO/9Vp/Ued8PMu" +
		"Kno+fbejcPZKRyy90/Q5NP/q+yUTDMMwDGPlywAW4fFbHQYAAA=="
	v2NonownerWAL = "H4sIAAAAAAAA/2JhAIMWDhYBEM0A5zNC+HwQfhMHq8CCzbP7OaRYOBhAMkIgUQaGNg5Wgfmdu5bzSXFwcAswSjFxMIKEGRi0YPJM" +
		"AifPnLrFJaUgwCjBoyTFC1bGmKvEWGWQYsEYwNjByDmBkXEDI1SfAZhkYOBgEniy40M/j5SaAKMEr5ICkj4tFsY8LgY03aJgXQzN" +
		"HEwCO5ctbWaR4hZglOBTYmXzDfNkRnXPnebde7nB7uEHuYcHr3uQ9D1ua9zKCtYnQNgfSPoO/LrxlwOsT5CwPgGIPgYOZoGbG3tv" +
		"80mxcTCCdCKF94ELMxYzSXFw8CCHN5L8wxWHLrBKcXAIIMuPglEwCkbBKBgFo2AUjIJRMApGwSgY2QAwAPP0SaEAEAAA"
)
