package clusterbootstrap

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestBootstrapMigrationHistoryPayloads(t *testing.T) {
	ctx := t.Context()
	const group, job, configuration, prepared = 2, 7, 9, 12
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return testutil.RequireType[store.MVCCActivationStore](t, st).StageMVCCActivation(tx, store.MVCCActivation{
			Group: group, Index: 11, ConfigurationIndex: configuration, Term: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2},
		})
	}))
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: group, JobID: job, Generation: 1, Lineage: [32]byte{1}},
		ConfigurationIndex: configuration, Start: []byte("a"), End: []byte("b")}
	prepare, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryPrepare})
	require.NoError(t, err)
	hold.PrepareIndex = prepared
	retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
	_, err = retainer.ApplyMVCCHistoryHold(ctx, prepared, hold, store.MVCCHistoryPrepare)
	require.NoError(t, err)
	hold.Floor = 1
	_, err = retainer.ApplyMVCCHistoryHold(ctx, prepared+1, hold, store.MVCCHistoryConfirm)
	require.NoError(t, err)
	confirm, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryConfirm,
		OldestRequiredTS: 1, Acknowledgments: []kv.MVCCHistoryAcknowledgment{{Replica: 1, PrepareIndex: prepared}}})
	require.NoError(t, err)
	release, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryRelease, ReleaseConfigurationIndex: 13})
	require.NoError(t, err)
	source := hold.Source
	source.SourceGroupID = 3
	promote, err := kv.MarshalMVCCPromotionPlan(store.MVCCPromotionPlan{Source: source, Hold: &hold, Done: true})
	require.NoError(t, err)
	cleanup, err := kv.PlanMigrationCleanup(ctx, st, &pb.CleanupMigrationRequest{
		JobId: job, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, KeyFamily: 1,
		RangeStart: hold.Start, RangeEnd: hold.End,
	}, hold)
	require.NoError(t, err)

	validate := BootstrapPayloadValidator(raftbootstrap.UUID{1})
	for name, payload := range map[string][]byte{
		"prepare": prepare, "confirm": confirm, "release": release, "promote": promote, "cleanup": cleanup,
	} {
		t.Run(name, func(t *testing.T) {
			for _, lane := range []raftadmission.Kind{raftadmission.Data, raftadmission.Maintenance} {
				require.NoError(t, validate(lane, group, payload))
				require.ErrorIs(t, validate(lane, group+1, payload), raftadmission.ErrClosed)
				require.ErrorIs(t, validate(lane, group, payload[:len(payload)-1]), ErrBootstrapAdmissionPayload)
				require.ErrorIs(t, validate(lane, group, append(bytes.Clone(payload), ' ')), ErrBootstrapAdmissionPayload)
			}
			for _, lane := range []raftadmission.Kind{raftadmission.Control, raftadmission.Catalog, raftadmission.HLC} {
				require.ErrorIs(t, validate(lane, group, payload), ErrBootstrapAdmissionPayload)
			}
		})
	}
}
