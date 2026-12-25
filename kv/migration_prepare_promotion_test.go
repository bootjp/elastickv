package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

type preparePromotionInterleavingStore struct {
	store.MVCCStore
	beforeStagedScan func()
}

func (s *preparePromotionInterleavingStore) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	s.runStagedScanHook(start)
	return s.MVCCStore.ScanAt(ctx, start, end, limit, ts)
}

func (s *preparePromotionInterleavingStore) ExportVersions(ctx context.Context, opts store.ExportVersionsOptions) (store.ExportVersionsResult, error) {
	s.runStagedScanHook(opts.StartKey)
	return s.MVCCStore.ExportVersions(ctx, opts)
}

func (s *preparePromotionInterleavingStore) runStagedScanHook(start []byte) {
	if s.beforeStagedScan != nil && bytes.Equal(start, distribution.MigrationStagedDataScanPrefix()) {
		callback := s.beforeStagedScan
		s.beforeStagedScan = nil
		callback()
	}
}

func TestPrepareDrainSeesLockPromotedDuringInspection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		fence []byte
	}{
		{name: "visible", fence: EncodeCommitTSFenceActivation()},
		{name: "history", fence: EncodePrefixCommitTSFenceActivation()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			fsm, st := newCommitTSFenceFSM(t)
			key := txnLockKey([]byte("secondary"))
			staged := distribution.MigrationStagedDataKey(7, key)
			require.NoError(t, st.PutAt(ctx, staged, encodeTxnLock(txnLock{PrimaryKey: []byte("primary"), StartTS: 200}), 200, 0))
			require.Nil(t, fsm.Apply(tc.fence))
			require.Nil(t, fsm.Apply(EncodePrepareEvidenceFence(0)))
			cmd, err := MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: 7})
			require.NoError(t, err)
			wrapped := &preparePromotionInterleavingStore{MVCCStore: st, beforeStagedScan: func() {
				require.IsType(t, store.PromoteVersionsResult{}, fsm.Apply(cmd))
			}}
			enabled, unproven, _, err := InspectPrepareEvidence(ctx, wrapped, 0)
			require.NoError(t, err)
			require.True(t, enabled)
			_, err = st.GetAt(ctx, key, ^uint64(0))
			require.NoError(t, err, "promotion moved the lock to the ordinary namespace")
			require.True(t, unproven, "the promoted lock must still block the drain")
		})
	}
}

type prepareHistoryOneVersionStore struct {
	store.MVCCStore
	pages      int
	emptyPages int
}

func (s *prepareHistoryOneVersionStore) ExportVersions(ctx context.Context, opts store.ExportVersionsOptions) (store.ExportVersionsResult, error) {
	s.pages++
	opts.MaxVersions = 1
	opts.MaxScannedBytes = 1
	page, err := s.MVCCStore.ExportVersions(ctx, opts)
	if len(page.Versions) == 0 && !page.Done {
		s.emptyPages++
	}
	return page, err
}

func TestPrepareDrainInspectsTombstoneHiddenStagedHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fsm, st := newCommitTSFenceFSM(t)
	staged := distribution.MigrationStagedDataKey(7, txnLockKey([]byte("secondary")))
	require.NoError(t, st.PutAt(ctx, staged, encodeTxnLock(txnLock{PrimaryKey: []byte("primary"), StartTS: 50}), 50, 0))
	require.NoError(t, st.DeleteAt(ctx, staged, 300))
	require.NoError(t, st.PutAt(ctx, distribution.MigrationStagedDataKey(7, []byte("!earlier")), []byte("filtered"), 50, 0))
	require.Nil(t, fsm.Apply(EncodeCommitTSFenceActivation()))
	require.Nil(t, fsm.Apply(EncodePrepareEvidenceFence(100)))

	wrapped := &prepareHistoryOneVersionStore{MVCCStore: st}
	enabled, unproven, _, err := InspectPrepareEvidence(ctx, wrapped, 0)
	require.NoError(t, err)
	require.True(t, enabled)
	require.False(t, unproven, "the original inspection observes only visible locks")
	require.Zero(t, wrapped.pages)

	require.Nil(t, fsm.Apply(EncodePrefixCommitTSFenceActivation()))
	enabled, unproven, _, err = InspectPrepareEvidence(ctx, wrapped, 0)
	require.NoError(t, err)
	require.True(t, enabled)
	require.True(t, unproven)
	require.GreaterOrEqual(t, wrapped.pages, 3, "inspection must continue past the filtered and tombstone pages")
	require.Positive(t, wrapped.emptyPages)
	wrapped.pages = 0

	_, unproven, _, err = InspectPrepareEvidence(ctx, wrapped, 100)
	require.NoError(t, err)
	require.False(t, unproven, "the positive-floor inspection retains its existing semantics")
	require.Zero(t, wrapped.pages)
}

type stagedPrepareHistoryExportStub struct {
	store.MVCCStore
	export func(store.ExportVersionsOptions) (store.ExportVersionsResult, error)
}

func (s stagedPrepareHistoryExportStub) ExportVersions(_ context.Context, opts store.ExportVersionsOptions) (store.ExportVersionsResult, error) {
	return s.export(opts)
}

func TestStagedPrepareHistoryRejectsInvalidExport(t *testing.T) {
	t.Parallel()
	exportErr := errors.New("export error")
	for _, tc := range []struct {
		name   string
		cursor []byte
		err    error
		want   error
	}{
		{name: "export error", err: exportErr, want: exportErr},
		{name: "missing cursor", want: store.ErrInvalidExportCursor},
		{name: "repeated cursor", cursor: []byte{1}, want: store.ErrInvalidExportCursor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := stagedPrepareHistoryExportStub{export: func(opts store.ExportVersionsOptions) (store.ExportVersionsResult, error) {
				require.Equal(t, uint64(stagedPrepareHistoryPageBytes), opts.MaxBytes)
				require.Equal(t, uint64(stagedPrepareHistoryPageBytes), opts.MaxScannedBytes)
				require.Equal(t, txnLockBatchScanPageSize, opts.MaxVersions)
				return store.ExportVersionsResult{NextCursor: tc.cursor}, tc.err
			}}
			scan := prepareDrainScan{history: true}
			_, err := scan.step(t.Context(), st)
			if err == nil {
				require.Equal(t, tc.cursor, scan.cursor)
				_, err = scan.step(t.Context(), st)
			}
			require.ErrorIs(t, err, tc.want)
		})
	}
}
