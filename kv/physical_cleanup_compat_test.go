package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// This suite also runs unchanged in b6607a179.
func TestPhysicalCleanupCompatibility(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			st := store.NewMVCCStore()
			if backend == "pebble" {
				var err error
				st, err = store.NewPebbleStore(t.TempDir())
				require.NoError(t, err)
			}
			defer func() { require.NoError(t, st.Close()) }()
			f := newKVFSMWithHLC(st, NewHLC())
			require.NoError(t, f.RecordAppliedConfiguration(9))
			alias := store.LegacyListMetaDeltaKey([]byte("x"), 20, 0)
			for i, tc := range []struct {
				key  []byte
				mode pb.MigrationCleanupMode
			}{
				{alias, pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_UNSPECIFIED},
				{distribution.MigrationStagedDataKey(7, []byte("key")), pb.MigrationCleanupMode(127)},
				{[]byte("!txn|meta|commit_ts_fence/enabled"), pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS},
			} {
				require.NoError(t, st.PutAt(t.Context(), tc.key, []byte("raw"), 10, 0))
				req := &pb.CleanupMigrationRequest{JobId: 7, Mode: tc.mode, RangeStart: tc.key,
					RangeEnd: store.PrefixScanEnd(tc.key), KeyFamily: distribution.MigrationFamilyUser,
					MaxCommitTs: 10, RequireConfigurationIndex: true, ExpectedConfigurationIndex: 8}
				frame, err := MarshalMigrationCleanupCommand(req)
				require.NoError(t, err)
				f.SetApplyIndex(uint64(10 + 2*i))
				require.ErrorIs(t, testutil.RequireType[error](t, f.Apply(frame)), ErrMigrationConfigurationChanged)
				req.ExpectedConfigurationIndex = 9
				frame, err = MarshalMigrationCleanupCommand(req)
				require.NoError(t, err)
				f.SetApplyIndex(uint64(11 + 2*i))
				page := testutil.RequireType[store.CleanupVersionsResult](t, f.Apply(append(frame, 0xf8, 0x07, 0x01)))
				require.EqualValues(t, 1, page.DeletedRows)
				require.True(t, page.Done)
				_, err = st.GetAt(t.Context(), tc.key, 20)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
			response := f.Apply([]byte{0x0d, 0xff})
			require.Error(t, testutil.RequireType[error](t, response))
			require.NoError(t, haltApplyOf(response))
		})
	}
}

func TestPhysicalExactCleanupCompatibility(t *testing.T) {
	for _, scoped := range []bool{false, true} {
		t.Run(map[bool]string{false: "requestless", true: "scoped"}[scoped], func(t *testing.T) {
			ctx := t.Context()
			st, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			defer func() { require.NoError(t, st.Close()) }()
			f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 2),
				WithMVCCActivationAuthorizer(func(context.Context, MVCCActivationCommand) error { return nil }))
			require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("old"), 1, 0))
			require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("anchor"), 2, 0))
			require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
				return testutil.RequireType[store.MVCCActivationStore](t, st).StageMVCCActivation(tx, store.MVCCActivation{
					Group: 2, Index: 11, ConfigurationIndex: 1, Term: 3, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
			}))
			req := &pb.CleanupMigrationRequest{JobId: 9, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
				RangeStart: []byte("n"), RangeEnd: []byte("o"), KeyFamily: 1, MaxVersions: 1, MaxCommitTs: 2}
			hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{JobID: 9, SourceGroupID: 2, Generation: 1, Index: 10, Lineage: [32]byte{7}},
				ConfigurationIndex: 1, PrepareIndex: 12, Start: req.RangeStart, End: req.RangeEnd}
			retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
			_, err = retainer.ApplyMVCCHistoryHold(ctx, 12, hold, store.MVCCHistoryPrepare)
			require.NoError(t, err)
			hold.Floor = 2
			_, err = retainer.ApplyMVCCHistoryHold(ctx, 13, hold, store.MVCCHistoryConfirm)
			require.NoError(t, err)
			var frame []byte
			if scoped {
				// Both fields were unknown to #1636. Field 23 is now used by
				// an RPC, but the scope hash includes the original wire order.
				req.ProtoReflect().SetUnknown([]byte{0xc0, 0x01, 0x01, 0xb8, 0x01, 0x81, 0x00})
				frame, err = PlanMigrationCleanup(ctx, st, req, hold)
			} else {
				plan, planErr := testutil.RequireType[store.MVCCCleanupPlanner](t, st).PlanMVCCCleanup(ctx, mvccCleanupOptions(req, 0), hold, nil)
				require.NoError(t, planErr)
				frame, err = MarshalMVCCCleanupPlan(plan)
			}
			require.NoError(t, err)
			f.SetApplyIndex(14)
			f.SetApplyNativeConfiguration(raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}})
			page := testutil.RequireType[store.CleanupVersionsResult](t, f.Apply(frame))
			require.EqualValues(t, 1, page.DeletedRows)
			_, err = st.GetAt(ctx, []byte("n"), 1)
			require.ErrorIs(t, err, store.ErrReadTSCompacted)
			rows, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
				StartKey: []byte("n"), EndKey: []byte("o"), MaxVersions: 10,
			})
			require.NoError(t, err)
			require.Len(t, rows.Versions, 1)
			require.EqualValues(t, 2, rows.Versions[0].CommitTS)
			value, err := st.GetAt(ctx, []byte("n"), 2)
			require.NoError(t, err)
			require.Equal(t, []byte("anchor"), value)
			index, present, err := f.LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, present)
			require.EqualValues(t, 14, index)
			for _, key := range []string{"version-adoption/v1", "version-retirement/v1"} {
				_, err := testutil.RequireType[store.RaftControlMetadataStore](t, st).ReadRaftControlMetadata(ctx, []byte(key))
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
		})
	}
}
