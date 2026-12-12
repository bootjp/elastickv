package store_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func retirementRequest(bracket uint64) *pb.MigrationV4RetireSourceBracketRequest {
	return &pb.MigrationV4RetireSourceBracketRequest{JobId: 7, SourceGroupId: 1, BracketId: bracket,
		SourceLineage: bytes.Repeat([]byte{1}, sha256.Size), HeaderDigest: bytes.Repeat([]byte{2}, sha256.Size),
		ManifestDigest: bytes.Repeat([]byte{3}, sha256.Size), ActivationDigest: bytes.Repeat([]byte{4}, sha256.Size),
		ReceiptDigest: bytes.Repeat([]byte{5}, sha256.Size)}
}

func retirementFSM(st store.MVCCStore) kv.FSM {
	return kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, 1), kv.WithRaftBootstrapIdentity(raftbootstrap.UUID{1}, 1))
}

func retirementHeader(t *testing.T, req *pb.MigrationV4RetireSourceBracketRequest, start, end []byte) *pb.MigrationV4JobHeader {
	t.Helper()
	manifest, err := distribution.PlanMigrationV4Manifest(start, end)
	require.NoError(t, err)
	digest := manifest.Digest()
	req.ManifestDigest = digest[:]
	for _, entry := range manifest.Entries() {
		if entry.BracketID == req.BracketId {
			return &pb.MigrationV4JobHeader{JobId: req.JobId, BracketId: req.BracketId, SourceGroupId: req.SourceGroupId,
				SourceLineage: req.SourceLineage, TargetGroupId: 2, TargetLineage: bytes.Repeat([]byte{2}, 32),
				SourceConfigurationIndex: 3, TargetConfigurationIndex: 5, OwnershipGeneration: "fixture-source-owner",
				DescriptorDigest: bytes.Repeat([]byte{3}, 32), RouteStart: start, RouteEnd: end,
				PhysicalStart: entry.Start, PhysicalEnd: entry.End, SourceHoldId: []byte("source-hold"),
				TargetHoldId: []byte("target-hold"), HistoryFloor: 1, FencedCut: 20}
		}
	}
	t.Fatal("unknown fixture bracket")
	return nil
}

func retireFrame(t *testing.T, req *pb.MigrationV4RetireSourceBracketRequest) []byte {
	t.Helper()
	frame, err := kv.MarshalRetireV4SourceBracket(req)
	require.NoError(t, err)
	return frame
}

func applyRetirementFrame(t *testing.T, f kv.FSM, index uint64, frame []byte) any {
	t.Helper()
	indexed, ok := f.(interface{ SetApplyIndex(uint64) })
	require.True(t, ok)
	indexed.SetApplyIndex(index)
	return f.Apply(frame)
}

func requireRetirementProgress(t *testing.T, st store.MVCCStore, index, epoch uint64, records int) {
	t.Helper()
	i, e, n := store.RetirementProgressForTest(t, st)
	require.Equal(t, index, i)
	require.Equal(t, epoch, e)
	require.Equal(t, records, n)
}

func openRetirementStore(t *testing.T, disk bool, dir string) store.MVCCStore {
	t.Helper()
	if !disk {
		return store.NewMVCCStore()
	}
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	return st
}

func requireRetirementResult(t *testing.T, response any, epoch uint64) *pb.MigrationV4RetireSourceBracketResult {
	t.Helper()
	result, ok := response.(*pb.MigrationV4RetireSourceBracketResult)
	require.True(t, ok, "apply returned %v", response)
	require.Equal(t, epoch, result.Epoch)
	require.NotEmpty(t, result.RetirementId)
	return result
}

func consumeVersionBeforeRetirement(t *testing.T, st store.MVCCStore, f kv.FSM) []byte {
	t.Helper()
	ctx := t.Context()
	catalog, err := distribution.NewCatalogStore(st).BuildBootstrapPlanAt(ctx, 1, []distribution.Route{{GroupID: 1, State: distribution.RouteStateActive}})
	require.NoError(t, err)
	require.NoError(t, st.ApplyMutationsRaftAtFenced(ctx, catalog.Mutations, catalog.ReadKeys, 1, 2, 0))
	control, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	require.NoError(t, control.ApplyRaftControlMetadata(ctx, func(entry context.Context) error {
		return control.StageRaftControlMetadata(entry, []byte("migration-version-identity"), []byte{3})
	}))
	require.Nil(t, applyRetirementFrame(t, f, 2, kv.EncodeCommitTSFenceActivation()))
	key := []byte("n-token")
	require.NoError(t, st.PutAt(ctx, key, []byte("before"), 10, 0))
	cas := func(start, commit uint64) []byte {
		wire, err := proto.Marshal(&pb.Request{IsTxn: true, Ts: start, VersionCasGroupId: 1, ObservedRouteVersion: 1,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: key, CommitTS: commit})},
				{Op: pb.Op_COMPARE_AND_SWAP, Key: key, ExpectedCommitTs: 10, Value: []byte("consumed")},
			}})
		require.NoError(t, err)
		return append([]byte(raftengine.VersionCASFrame), wire...)
	}
	require.Nil(t, applyRetirementFrame(t, f, 3, cas(15, 20)))
	retry := cas(35, 40)
	response, ok := applyRetirementFrame(t, f, 4, retry).(error)
	require.True(t, ok)
	require.ErrorIs(t, response, kv.ErrCASMismatch)
	return retry
}

func TestV4SourceRetirementAcrossRetention(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		for _, history := range []string{"full", "compact"} {
			t.Run(backend+"/"+history, func(t *testing.T) {
				testV4SourceRetirementAcrossRetention(t, backend == "pebble", history == "compact")
			})
		}
	}
}

func testV4SourceRetirementAcrossRetention(t *testing.T, disk, compact bool) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	st := openRetirementStore(t, disk, dir)
	defer func() { require.NoError(t, st.Close()) }()
	f := retirementFSM(st)
	store.InitializeRetirementEpochForTest(t, st)
	retry := consumeVersionBeforeRetirement(t, st, f)
	if compact {
		require.NoError(t, st.Compact(ctx, 21))
	}
	store.InstallSourceCutoverForTest(t, st)
	req := retirementRequest(1)
	start, end := []byte("n"), []byte("o")
	store.PinRetirementForTest(t, st, req, retirementHeader(t, req, start, end), 10)
	frame := retireFrame(t, req)
	before := store.PhysicalRetirementRowsForTest(t, st, start, end)
	if compact {
		require.Len(t, before, 1)
	} else {
		require.Len(t, before, 2)
		row, err := store.GetVersionAt(ctx, st, []byte("n-token"), 10)
		require.NoError(t, err)
		require.EqualValues(t, 10, row.TS)
		require.Equal(t, []byte("before"), row.Value)
	}
	result := requireRetirementResult(t, applyRetirementFrame(t, f, 11, frame), 2)
	require.Equal(t, before, store.PhysicalRetirementRowsForTest(t, st, start, end))
	requireRetirementProgress(t, st, 11, 2, 1)
	check := func() {
		t.Helper()
		for _, ts := range []uint64{10, 20, 25, 40} {
			_, err := store.GetVersionAt(ctx, st, []byte("n-token"), ts)
			if compact && ts < 21 {
				require.ErrorIs(t, err, store.ErrReadTSCompacted)
				continue
			}
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		}
	}
	check()
	for _, index := range []uint64{11, 12} {
		replayed := requireRetirementResult(t, applyRetirementFrame(t, f, index, frame), 2)
		require.True(t, proto.Equal(result, replayed))
		requireRetirementProgress(t, st, index, 2, 1)
	}
	req.HeaderDigest[0]++
	conflict, ok := applyRetirementFrame(t, f, 13, retireFrame(t, req)).(error)
	require.True(t, ok)
	require.ErrorIs(t, conflict, store.ErrVersionRetirementConflict)
	requireRetirementProgress(t, st, 13, 2, 1)
	response, ok := applyRetirementFrame(t, f, 14, retry).(error)
	require.True(t, ok)
	require.ErrorIs(t, response, kv.ErrVersionCASUnavailable)
	st = reopenRetirementStore(t, st, disk, dir)
	f = retirementFSM(st)
	requireRetirementProgress(t, st, 14, 2, 1)
	require.True(t, proto.Equal(result, requireRetirementResult(t, applyRetirementFrame(t, f, 15, frame), 2)))
	check()
	store.ReturnRetiredRowsForTest(t, st, 16)
	api, ok := st.(store.VersionRetirementStore)
	require.True(t, ok)
	sweep, err := api.ReclaimVersionRetirement(ctx, 7, result.RetirementId)
	require.NoError(t, err)
	// Only the retired n-token@20 remains eligible. In the full-history
	// case the later adoption replaced the physical n-token@10 in place.
	require.True(t, sweep.Done)
	require.EqualValues(t, 1, sweep.DeletedRows)
	row, err := store.GetVersionAt(ctx, st, []byte("n-token"), 30)
	require.NoError(t, err)
	require.Equal(t, uint64(10), row.TS)
	require.Equal(t, []byte("returned"), row.Value)
	require.EqualValues(t, 1000, row.ExpireAt)
	rows := store.PhysicalRetirementRowsForTest(t, st, start, end)
	require.Len(t, rows, 2)
	var tombstones []uint64
	for _, row := range rows {
		if row.Tombstone && string(row.Key) == "n-deleted" {
			tombstones = append(tombstones, row.CommitTS)
		}
	}
	require.Equal(t, []uint64{12}, tombstones)
}

func reopenRetirementStore(t *testing.T, st store.MVCCStore, disk bool, dir string) store.MVCCStore {
	t.Helper()
	if disk {
		require.NoError(t, st.Close())
		return openRetirementStore(t, true, dir)
	}
	snap, err := st.Snapshot()
	require.NoError(t, err)
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, st.Close())
	st = store.NewMVCCStore()
	require.NoError(t, st.Restore(&raw))
	return st
}

func TestV4SourceRetirementAliasAnchor(t *testing.T) {
	for _, kind := range []string{"memory", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			st := openRetirementStore(t, kind == "pebble", t.TempDir())
			defer func() { require.NoError(t, st.Close()) }()
			f := retirementFSM(st)
			store.InitializeRetirementEpochForTest(t, st)
			key := store.LegacyListMetaDeltaKey([]byte("x"), 20, 0)
			require.NoError(t, st.PutAt(ctx, key, []byte("base"), 10, 0))
			require.NoError(t, st.PutAt(ctx, key, store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1}), 20, 0))
			store.InstallSourceCutoverForTest(t, st)
			req := retirementRequest(uint64(distribution.MigrationFamilyLegacyListMetaDelta))
			header := retirementHeader(t, req, []byte("m"), []byte("z"))
			store.PinRetirementForTest(t, st, req, header, 10)
			result := requireRetirementResult(t, applyRetirementFrame(t, f, 11, retireFrame(t, req)), 2)
			api, ok := st.(store.VersionRetirementStore)
			require.True(t, ok)
			page, err := api.ReclaimVersionRetirement(ctx, 7, result.RetirementId)
			require.NoError(t, err)
			require.True(t, page.Done)
			require.Zero(t, page.DeletedRows)
			require.Len(t, store.PhysicalRetirementRowsForTest(t, st, header.PhysicalStart, header.PhysicalEnd), 2)
			_, err = st.GetAt(ctx, key, 30)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			store.RequireRetiredAliasProjectionForTest(t, st)
			snap, err := st.Snapshot()
			require.NoError(t, err)
			var raw bytes.Buffer
			_, err = snap.WriteTo(&raw)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			restored := openRetirementStore(t, kind == "pebble", t.TempDir())
			defer func() { require.NoError(t, restored.Close()) }()
			require.NoError(t, restored.Restore(&raw))
			restoreFSM := retirementFSM(restored)
			store.RequireRetiredAliasProjectionForTest(t, restored)
			require.True(t, proto.Equal(result, requireRetirementResult(t, applyRetirementFrame(t, restoreFSM, 11, retireFrame(t, req)), 2)))
		})
	}
}

func TestV4SourceRetirementRequiresPriorReceipt(t *testing.T) {
	for _, kind := range []string{"memory", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			st := openRetirementStore(t, kind == "pebble", t.TempDir())
			defer func() { require.NoError(t, st.Close()) }()
			f := retirementFSM(st)
			store.InitializeRetirementEpochForTest(t, st)
			store.InstallSourceCutoverForTest(t, st)
			applier, ok := st.(store.RaftEntryApplier)
			require.True(t, ok)
			control, ok := st.(store.RaftControlMetadataStore)
			require.True(t, ok)
			require.NoError(t, applier.ApplyRaftEntry(ctx, 10, func(entry context.Context) error {
				_, err := store.StageRaftEntryProgress(entry, 10)
				return err
			}))
			req := retirementRequest(1)
			key, receipt := store.RetirementReceiptForTest(t, req, retirementHeader(t, req, []byte("n"), []byte("o")))
			frame := retireFrame(t, req)
			stageReceipt := func(entry context.Context) error {
				return control.StageRaftControlMetadata(entry, key, receipt)
			}
			err := applier.ApplyRaftEntry(ctx, 11, func(entry context.Context) error {
				require.NoError(t, stageReceipt(entry))
				_, _, err := store.StageV4SourceRetirement(entry, 11, 1, frame[2:])
				return err
			})
			require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
			requireRetirementProgress(t, st, 10, 1, 0)
			_, err = control.ReadRaftControlMetadata(ctx, key)
			require.ErrorIs(t, err, store.ErrKeyNotFound)

			require.NoError(t, applier.ApplyRaftEntry(ctx, 11, stageReceipt))
			requireRetirementResult(t, applyRetirementFrame(t, f, 12, frame), 2)
			requireRetirementProgress(t, st, 12, 2, 1)
		})
	}
}

func TestV4SourceRetirementAuthorityAndRollback(t *testing.T) {
	for _, kind := range []string{"memory", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			st := openRetirementStore(t, kind == "pebble", t.TempDir())
			defer func() { require.NoError(t, st.Close()) }()
			f := retirementFSM(st)
			store.InitializeRetirementEpochForTest(t, st)
			require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("present"), 10, 0))
			store.InstallSourceCutoverForTest(t, st)
			req := retirementRequest(1)
			header := retirementHeader(t, req, []byte("n"), []byte("o"))
			store.PinRetirementForTest(t, st, req, header, 10)
			frame := retireFrame(t, req)
			for _, mutate := range []func(*pb.MigrationV4RetireSourceBracketRequest){
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.ReceiptDigest[0]++ },
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.SourceLineage[0]++ },
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.ActivationDigest[0]++ },
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.SourceGroupId++ },
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.JobId++ },
				func(m *pb.MigrationV4RetireSourceBracketRequest) { m.BracketId++ },
			} {
				wrong := proto.CloneOf(req)
				mutate(wrong)
				require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, 11, retireFrame(t, wrong)))
				requireRetirementProgress(t, st, 10, 1, 0)
			}
			for _, broken := range [][]byte{frame[:1], {frame[0], 2}, frame[:len(frame)-1], append(bytes.Clone(frame), frame[2:]...)} {
				require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, 11, broken))
				requireRetirementProgress(t, st, 10, 1, 0)
			}
			require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, 0, frame))
			require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, 10, frame))
			applier, ok := st.(store.RaftEntryApplier)
			require.True(t, ok)
			err := applier.ApplyRaftEntry(ctx, 11, func(entry context.Context) error {
				result, conflict, err := store.StageV4SourceRetirement(entry, 11, 1, frame[2:])
				require.NoError(t, err)
				require.False(t, conflict)
				require.NotEmpty(t, result.RetirementId)
				return io.ErrClosedPipe
			})
			require.ErrorIs(t, err, io.ErrClosedPipe)
			requireRetirementProgress(t, st, 10, 1, 0)
			require.NoError(t, st.PutAt(ctx, store.MigrationConfigurationIndexKey(), binary.BigEndian.AppendUint64(nil, 4), 32, 0))
			require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, 11, frame))
			requireRetirementProgress(t, st, 10, 1, 0)
			got, err := st.GetAt(ctx, []byte("n"), 40)
			require.NoError(t, err)
			require.Equal(t, []byte("present"), got)
		})
	}
}

func TestV4SourceRetirementManifestDispositions(t *testing.T) {
	for _, kind := range []string{"memory", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			st := openRetirementStore(t, kind == "pebble", t.TempDir())
			defer func() { require.NoError(t, st.Close()) }()
			f := retirementFSM(st)
			store.InitializeRetirementEpochForTest(t, st)
			store.InstallSourceCutoverForTest(t, st)
			index := uint64(10)
			for _, tc := range []struct {
				family uint32
				change func(*pb.MigrationV4JobHeader)
			}{
				{family: distribution.MigrationFamilyTxnLock},
				{family: distribution.MigrationFamilySQSPartitionedMessageData},
				{distribution.MigrationFamilyUser, func(h *pb.MigrationV4JobHeader) { h.PhysicalEnd = []byte("p") }},
				{distribution.MigrationFamilyUser, func(h *pb.MigrationV4JobHeader) { h.FencedCut = 101 }},
				{distribution.MigrationFamilyUser, func(h *pb.MigrationV4JobHeader) { h.SourceHoldId = nil }},
				{distribution.MigrationFamilyUser, func(h *pb.MigrationV4JobHeader) { h.TargetGroupId++ }},
			} {
				req := retirementRequest(uint64(tc.family))
				header := retirementHeader(t, req, []byte("n"), []byte("o"))
				if tc.change != nil {
					tc.change(header)
				}
				store.PinRetirementForTest(t, st, req, header, index)
				require.Implements(t, (*interface{ HaltApply() error })(nil), applyRetirementFrame(t, f, index+1, retireFrame(t, req)))
				requireRetirementProgress(t, st, index, 1, 0)
				index++
			}
			req := retirementRequest(uint64(distribution.MigrationFamilyUser))
			header := retirementHeader(t, req, []byte("n"), []byte("o"))
			store.PinRetirementForTest(t, st, req, header, index)
			requireRetirementResult(t, applyRetirementFrame(t, f, index+1, retireFrame(t, req)), 2)
			requireRetirementProgress(t, st, index+1, 2, 1)
		})
	}
}

func TestV4SourceRetirementSyncFailure(t *testing.T) {
	dir := t.TempDir()
	st := openRetirementStore(t, true, dir)
	defer func() { require.NoError(t, st.Close()) }()
	f := retirementFSM(st)
	store.InitializeRetirementEpochForTest(t, st)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("visible"), 10, 0))
	store.InstallSourceCutoverForTest(t, st)
	req := retirementRequest(1)
	store.PinRetirementForTest(t, st, req, retirementHeader(t, req, []byte("n"), []byte("o")), 10)
	store.DisableRetirementWALForTest(t, st, dir)
	halt, ok := applyRetirementFrame(t, f, 11, retireFrame(t, req)).(interface{ HaltApply() error })
	require.True(t, ok)
	require.ErrorContains(t, halt.HaltApply(), "WAL disabled")
	requireRetirementProgress(t, st, 10, 1, 0)
	row, err := st.GetAt(t.Context(), []byte("n"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("visible"), row)
}
