package kv

import (
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestDynamoItemReceiptProtectedExportAndVerification(t *testing.T) {
	ctx := t.Context()
	opened, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, opened.Close()) })
	st, ok := opened.(interface {
		store.MVCCStore
		store.MVCCHistoryRetainer
		v4ExportPlanner
	})
	require.True(t, ok)
	primary := []byte(DynamoItemPrefix + "table|1|item\x00\x01")
	receipt := store.DynamoItemReceiptKey(primary)
	other := store.DynamoItemReceiptKey([]byte(DynamoItemPrefix + "unrelated|1|item\x00\x01"))
	route := dynamoRouteKey(primary)
	end := store.PrefixScanEnd(route)
	manifest, err := distribution.PlanMigrationV4Manifest(route, end)
	require.NoError(t, err)

	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{JobID: 4, SourceGroupID: 2,
		Generation: 1, Index: 8, Lineage: [32]byte{3}}, ConfigurationIndex: 1, PrepareIndex: 9,
		Start: route, End: end}
	_, err = st.ApplyMVCCHistoryHold(ctx, 9, hold, store.MVCCHistoryPrepare)
	require.NoError(t, err)
	hold.Floor = 10
	_, err = st.ApplyMVCCHistoryHold(ctx, 10, hold, store.MVCCHistoryConfirm)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, receipt, []byte("moved"), 12, 0))
	require.NoError(t, st.PutAt(ctx, other, []byte("stays"), 13, 0))

	for _, entry := range manifest.Entries() {
		if entry.Family != distribution.MigrationFamilyTxnMeta {
			continue
		}
		require.Equal(t, distribution.MigrationV4Export, entry.Disposition)
		header := &v4.JobHeader{JobID: 4, SourceGroupID: 2, TargetGroupID: 7,
			SourceLineage: []byte("source"), TargetLineage: []byte("target"),
			OwnershipGeneration: "0123456789abcdef", DescriptorDigest: restoredRouteDigest(t),
			SourceConfigurationIndex: 1, TargetConfigurationIndex: 5, BracketID: entry.BracketID,
			RouteStart: route, RouteEnd: end, PhysicalStart: entry.Start, PhysicalEnd: entry.End,
			SourceHoldID: []byte("source hold"), TargetHoldID: []byte("target hold"), HistoryFloor: 10, FencedCut: 14}
		codec := migrationwire.Codec{}
		limits := store.MigrationV4PageLimits{ScanRows: 32, Rows: 16, KeyBytes: 4096, Bytes: 65536}
		source := v4BracketProjection(header, entry)
		page, err := st.PlanV4ExportPage(ctx, codec, source, hold, limits, 1, nil)
		require.NoError(t, err)
		require.True(t, page.Page.Terminal)
		require.Len(t, page.Page.OrderedEvents.Events, 1)
		require.Equal(t, receipt, page.Page.OrderedEvents.Events[0].RawKey)
		require.Equal(t, []byte("moved"), page.Page.OrderedEvents.Events[0].Payload)
		target := v4BracketProjection(header.Clone(), entry)
		require.NoError(t, store.VerifyV4SourceExportPage(codec, target, limits, &page.Page, page.Evidence))
		return
	}
	t.Fatal("manifest omits the transaction metadata bracket")
}

// The first two operations are planned against the same snapshot. The
// unchanged V4 receipt serializes their commits even on different items.
func TestDynamoReceiptConflictAtActivation(t *testing.T) {
	t.Parallel()
	first := []byte(DynamoItemPrefix + "table|1|item-a\x00\x01")
	second := []byte(DynamoItemPrefix + "table|1|item-b\x00\x01")
	for _, tc := range []struct {
		name     string
		item     bool
		key      []byte
		conflict bool
	}{
		{"mixed V4", false, second, true},
		{"activated distinct items", true, second, false},
		{"activated same item", true, first, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
			require.True(t, ok)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			if tc.item {
				activateItemTestFSM(t, fsm)
			}
			write := func(key []byte, ts uint64, value string) error {
				req := onePhaseReq(10, ts, 0, key, []byte(value))
				if tc.item {
					return applyItemAttempt(t, fsm, req)
				}
				return applyFSMRequest(t, fsm, req)
			}
			require.NoError(t, write(first, 20, "a"))
			err := write(tc.key, 30, "b")
			if tc.conflict {
				require.ErrorIs(t, err, store.ErrWriteConflict)
			} else {
				require.NoError(t, err)
			}
			found, err := st.CommittedVersionAt(t.Context(), tc.key, 30)
			require.NoError(t, err)
			require.Equal(t, !tc.conflict, found)
		})
	}
}

func applyItemAttempt(t *testing.T, fsm *kvFSM, req *pb.Request) error {
	t.Helper()
	req.Mutations[0].Value[0] = txnMetaVersionV5
	payload, err := marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req}, false)
	require.NoError(t, err)
	fsm.SetApplyIndex(fsm.pendingApplyIdx + 1)
	v := fsm.Apply(payload)
	if v == nil {
		return nil
	}
	verdict, ok := v.(error)
	require.True(t, ok, "unexpected verdict %T", v)
	return verdict
}

func activateItemTestFSM(t *testing.T, fsm *kvFSM) {
	t.Helper()
	n := raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}
	fsm.SetApplyIndex(2)
	require.Nil(t, fsm.Apply(attemptMarker(1, n)))
	fsm.SetApplyIndex(3)
	require.Nil(t, fsm.Apply(dynamoActivationMarker(1, n)))
}

func TestDynamoItemReceiptGeneration(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
	require.True(t, ok)
	activateItemTestFSM(t, fsm)
	reader, ok := st.(store.ExactValueReader)
	require.True(t, ok)
	for i, suffix := range []string{"table|1|a\x00\x01", "table|2|a\x00\x01"} {
		key := []byte(DynamoItemPrefix + suffix)
		ts := uint64(20 + 10*i)
		req := onePhaseReq(ts-5, ts, 0, key, []byte("v"))
		require.NoError(t, applyItemAttempt(t, fsm, req))
		digest := sha256.Sum256(key)
		receipt := append([]byte(store.DynamoItemReceiptPrefix), key...)
		receipt = append(receipt, digest[:]...)
		raw, found, err := reader.CommittedValueAt(t.Context(), receipt, ts)
		require.NoError(t, err)
		require.True(t, found)
		id := sha256.Sum256(append(key, 'v'))
		require.Equal(t, append(id[:16:16], digest[:]...), raw)
	}
}

func TestDynamoItemRetryAfterUnappliedAttempt(t *testing.T) {
	f := dynamoReceiptFixture(t)
	activateItemTestFSM(t, f)
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	ctx := t.Context()
	// The first dispatch at 30 never reached apply.
	for _, cut := range []struct{ commit, previous uint64 }{{50, 30}, {60, 50}} {
		req := itemReceiptRequest(key, 21, cut.commit, cut.previous, "after")
		require.NoError(t, applyItemAttempt(t, f, req))
		meta, err := DecodeTxnMeta(req.Mutations[0].Value)
		require.NoError(t, err)
		v, err := f.store.GetAt(ctx, key, 50)
		require.NoError(t, err)
		require.Equal(t, "after", string(v))
		match, err := txnReceiptAtKey(ctx, f.store, meta.AttemptID, 50, meta.attemptReceiptKey())
		require.NoError(t, err)
		require.True(t, match)
		for _, k := range [][]byte{key, meta.attemptReceiptKey()} {
			ts, ok, err := f.store.LatestCommitTS(ctx, k)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, uint64(50), ts)
		}
	}
}
