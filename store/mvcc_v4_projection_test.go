package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/s3keys"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

type projectionTestStore interface {
	MVCCStore
	v4ProjectionSource
}

func TestV4ProjectionReclaimedDecision(t *testing.T) {
	ctx := t.Context()
	prefix := []byte(txnDecisionCommitPrefix)
	key := binary.BigEndian.AppendUint64(append(bytes.Clone(prefix), 'k'), 10)
	live := binary.BigEndian.AppendUint64(append(bytes.Clone(prefix), 'k'), 11)
	decision := InternalRecordTombstone{Key: key, CommitTS: 20}
	h := ordinaryManifestHeader()
	h.BracketID, h.HistoryFloor = 3, 30 // txn commit, cut 40
	h.RouteStart, h.RouteEnd = []byte("k"), []byte("l")
	h.PhysicalStart, h.PhysicalEnd = prefix, PrefixScanEnd(prefix)
	p, err := newV4Projection(testV4Codec, h, &MigrationV4BracketProjection{Header: h, SelectKey: func(k []byte) (bool, error) {
		return bytes.Equal(k, key) || bytes.Equal(k, live), nil
	}})
	require.NoError(t, err)
	limits := MigrationV4PageLimits{ScanRows: 1, Rows: 1, KeyBytes: len(live), Bytes: 1024}
	var firstPage, lastPage, firstSeal []byte
	for i := range 2 {
		st := openTestMemComparableStore(t, pebbleMemComparableKeys)
		require.NoError(t, st.PutAt(ctx, key, []byte("predecessor"), 12, 0))
		require.NoError(t, st.PutAt(ctx, key, binary.BigEndian.AppendUint64([]byte{1}, 20), 20, 0))
		require.NoError(t, st.PutAt(ctx, live, binary.BigEndian.AppendUint64([]byte{1}, 35), 35, 0))
		require.NoError(t, st.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
			if err := st.StageTxnDecisionGCTombstones(tx, []InternalRecordTombstone{decision}); err != nil {
				return err
			}
			return st.StageTxnDecisionGCState(tx, TxnDecisionGCState{Groups: []uint64{2}, Floor: 20, DrainedIndex: 2, RetiredIndex: 3})
		}))
		st.SetMinRetainedTS(20)
		if i == 0 {
			_, err := st.ReclaimTxnDecisionGC(ctx, []InternalRecordTombstone{decision}, nil)
			require.NoError(t, err)
		}
		present, err := st.CommittedVersionAt(ctx, key, 20)
		require.NoError(t, err)
		require.Equal(t, i == 1, present)
		hold := prepareTestHistoryHoldRange(t, st, h.RouteStart, h.RouteEnd)
		hold.Floor = h.HistoryFloor
		_, err = st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
		require.NoError(t, err)
		require.NoError(t, st.ApplyRaftEntry(ctx, 14, func(tx context.Context) error {
			page, err := p.page(tx, st, 1, nil, limits)
			require.NoError(t, err)
			require.Len(t, page.OrderedEvents.Events, 1)
			require.Equal(t, live, page.OrderedEvents.Events[0].RawKey)
			last, err := p.page(tx, st, 2, page.NextCursor, limits)
			require.NoError(t, err)
			require.True(t, last.Terminal)
			seal, err := (&v4Staging{v4AliasProjection: p}).sourceSeal(tx, st, limits)
			require.NoError(t, err)
			require.EqualValues(t, 1, seal.EventCount)
			if i == 0 {
				firstPage, lastPage, firstSeal = v4Wire(t, page), v4Wire(t, last), v4Wire(t, seal)
			} else {
				require.Equal(t, firstPage, v4Wire(t, page))
				require.Equal(t, lastPage, v4Wire(t, last))
				require.Equal(t, firstSeal, v4Wire(t, seal))
			}
			return nil
		}))
	}

	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.DeleteAt(ctx, key, 20))
	page, err := p.page(ctx, st, 1, nil, limits)
	require.NoError(t, err)
	require.Len(t, page.OrderedEvents.Events, 1)
	require.Equal(t, v4Delete, page.OrderedEvents.Events[0].Kind)
}

func TestV4ProjectionOrdinaryDecisionTombstoneScanBudget(t *testing.T) {
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	prefix := []byte(txnDecisionCommitPrefix)
	var keyBytes int
	for _, start := range []uint64{10, 11} {
		key := binary.BigEndian.AppendUint64(append(bytes.Clone(prefix), 'k'), start)
		require.NoError(t, st.DeleteAt(ctx, key, 20))
		keyBytes += len(key)
	}
	h := ordinaryManifestHeader()
	h.BracketID, h.HistoryFloor = 3, 30
	h.RouteStart, h.RouteEnd = []byte("k"), []byte("l")
	h.PhysicalStart, h.PhysicalEnd = prefix, PrefixScanEnd(prefix)
	p, err := newV4Projection(testV4Codec, h, &MigrationV4BracketProjection{Header: h, SelectKey: func([]byte) (bool, error) {
		return false, nil
	}})
	require.NoError(t, err)
	require.NoError(t, st.ApplyRaftEntry(ctx, 4, func(tx context.Context) error {
		for _, limits := range []MigrationV4PageLimits{{1, 1, keyBytes, 1024}, {2, 2, keyBytes - 1, 1024}} {
			page, err := p.page(tx, st, 1, nil, limits)
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			require.Nil(t, page)
			seal, err := (&v4Staging{v4AliasProjection: p}).sourceSeal(tx, st, limits)
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			require.Nil(t, seal)
		}
		page, err := p.page(tx, st, 1, nil, MigrationV4PageLimits{2, 2, keyBytes, 1024})
		require.NoError(t, err)
		require.True(t, page.Terminal)
		require.Empty(t, page.OrderedEvents.Events)
		return nil
	}))
}

func TestV4ProjectionReclaimedRedisFence(t *testing.T) {
	ctx := t.Context()
	key := []byte("!redis|txn-wide-set|k")
	candidates := []RedisFenceRetirement{{Key: key, CommitTS: 20}}
	h := ordinaryManifestHeader()
	h.BracketID, h.HistoryFloor = 12, 30 // Redis legacy bracket, cut 40.
	h.RouteStart, h.RouteEnd = []byte("k"), []byte("l")
	h.PhysicalStart, h.PhysicalEnd = []byte("!redis|"), PrefixScanEnd([]byte("!redis|"))
	p, err := newV4Projection(testV4Codec, h, &MigrationV4BracketProjection{Header: h, SelectKey: func(k []byte) (bool, error) {
		return bytes.Equal(k, key), nil
	}})
	require.NoError(t, err)
	limits := MigrationV4PageLimits{1, 1, len(key), 1024}
	var firstPage, firstSeal []byte
	for i := range 2 {
		st := openTestMemComparableStore(t, pebbleMemComparableKeys)
		require.NoError(t, st.PutAt(ctx, key, []byte("predecessor"), 12, 0))
		stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
		require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 20, 0))
		gc := stageRedisFenceGCForTest(t, st, 2, RedisFenceGCBatch{ExpectedSequence: 1, Candidates: candidates})
		require.EqualValues(t, 1, gc.Retired)
		require.NoError(t, st.ApplyRaftEntry(ctx, 3, func(tx context.Context) error { return st.StageInheritedRedisFenceFloor(tx, 25) }))
		st.SetMinRetainedTS(25)
		if i == 0 {
			require.NoError(t, st.ReclaimRedisFenceGC(ctx, candidates))
		}
		found, err := st.CommittedVersionAt(ctx, key, 20)
		require.NoError(t, err)
		require.Equal(t, i == 1, found)
		hold := prepareTestHistoryHoldRange(t, st, h.RouteStart, h.RouteEnd)
		hold.Floor = h.HistoryFloor
		_, err = st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
		require.NoError(t, err)
		require.NoError(t, st.ApplyRaftEntry(ctx, 14, func(tx context.Context) error {
			page, err := p.page(tx, st, 1, nil, limits)
			require.NoError(t, err)
			require.True(t, page.Terminal)
			require.Empty(t, page.OrderedEvents.Events)
			seal, err := (&v4Staging{v4AliasProjection: p}).sourceSeal(tx, st, limits)
			require.NoError(t, err)
			require.Zero(t, seal.EventCount)
			if i == 0 {
				firstPage, firstSeal = v4Wire(t, page), v4Wire(t, seal)
			} else {
				require.Equal(t, firstPage, v4Wire(t, page))
				require.Equal(t, firstSeal, v4Wire(t, seal))
			}
			return nil
		}))
	}
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.PutAt(ctx, key, []byte(redisFenceGCTombstoneValue), 20, 0))
	page, err := p.page(ctx, st, 1, nil, limits)
	require.NoError(t, err)
	require.Len(t, page.OrderedEvents.Events, 1)
	require.Equal(t, v4Value, page.OrderedEvents.Events[0].Kind)
	require.NoError(t, st.DeleteAt(ctx, key, 20))
	page, err = p.page(ctx, st, 1, nil, limits)
	require.NoError(t, err)
	require.Len(t, page.OrderedEvents.Events, 1)
	require.Equal(t, v4Delete, page.OrderedEvents.Events[0].Kind)
}

func TestV4ProjectionResumesAcrossLocalBlobs(t *testing.T) {
	checkV4LocalPrefix(t, []byte("!s3|a"), []byte(s3keys.ChunkBlobPrefix), s3keys.ChunkBlobKey([32]byte{1}))
}

func TestV4ProjectionResumesAcrossLocalRedisIndex(t *testing.T) {
	checkV4LocalPrefix(t, []byte("!txn|meta|a"), []byte(RedisKeyIndexPrefix), []byte(RedisKeyIndexPrefix+"name"))
}

func checkV4LocalPrefix(t *testing.T, left, prefix, local []byte) {
	t.Helper()
	right := PrefixScanEnd(prefix)
	h := ordinaryManifestHeader()
	h.PhysicalStart, h.PhysicalEnd = left, PrefixScanEnd(right)
	p, err := newV4Projection(testV4Codec, h, &MigrationV4BracketProjection{Header: h, SelectKey: func(key []byte) (bool, error) {
		require.False(t, bytes.HasPrefix(key, prefix))
		return true, nil
	}})
	require.NoError(t, err)
	limits := MigrationV4PageLimits{ScanRows: 1, Rows: 1, KeyBytes: 128, Bytes: 512}
	for _, src := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		for _, key := range [][]byte{left, local, right} {
			require.NoError(t, src.PutAt(t.Context(), key, []byte("v"), 20, 0))
		}
		var prior *v4.Cursor
		for i, key := range [][]byte{left, right} {
			page, err := p.page(t.Context(), src, uint64(i+1), prior, limits)
			require.NoError(t, err)
			require.Len(t, page.OrderedEvents.Events, 1)
			require.Equal(t, key, page.NextCursor.RawKey)
			prior = page.NextCursor
		}
		page, err := p.page(t.Context(), src, 3, prior, limits)
		require.NoError(t, err)
		require.True(t, page.Terminal)
		_, err = p.page(t.Context(), src, 2, &v4.Cursor{RawKey: local, OriginalTS: 20}, limits)
		require.ErrorIs(t, err, ErrInvalidExportCursor)
	}
}

func TestV4ProjectionRejectsMalformedZeroSlot(t *testing.T) {
	key := []byte(ReplicatedControlPrefix + "state")
	for _, versions := range [][]VersionedValue{nil, {{TS: 0, Tombstone: true}}, {{TS: 0, ExpireAt: 1}}, {{}, {}}} {
		src := newMVCCStore()
		src.tree.Put(key, versions)
		_, err := src.walkV4Keys(t.Context(), key, PrefixScanEnd(key), exportCursorPosition{}, nil)
		require.ErrorIs(t, err, errV4Stream)
	}
}

func projectionHeader(start, end string, floor, cut uint64) *v4.JobHeader {
	prefix := []byte(LegacyListMetaDeltaPrefix)
	return &v4.JobHeader{BracketID: 43, DescriptorDigest: make([]byte, sha256.Size), PhysicalStart: prefix, PhysicalEnd: PrefixScanEnd(prefix), RouteStart: []byte(start), RouteEnd: []byte(end), HistoryFloor: floor, FencedCut: cut}
}

func projectionPages(t *testing.T, s v4ProjectionSource, h *v4.JobHeader, limits v4ProjectionLimits) ([]*v4.Event, [][]byte) {
	t.Helper()
	p, err := newV4Projection(testV4Codec, h, nil)
	require.NoError(t, err)
	var prior *v4.Cursor
	var events []*v4.Event
	var pages [][]byte
	for seq := uint64(1); seq <= 100; seq++ {
		page, err := p.page(t.Context(), s, seq, prior, limits)
		require.NoError(t, err)
		raw, err := testV4Codec.EncodePage(page)
		require.NoError(t, err)
		require.LessOrEqual(t, len(raw), limits.Bytes)
		require.NoError(t, testV4Codec.DecodePage(raw, &v4.Page{}))
		pages = append(pages, raw)
		events = append(events, page.OrderedEvents.Events...)
		if page.Terminal {
			return events, pages
		}
		prior = page.NextCursor
	}
	t.Fatal("projection did not finish")
	return nil, nil
}

func TestV4ProjectionSecondSplit(t *testing.T) {
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	base := []byte("base")
	delta := MarshalListMetaDelta(ListMetaDelta{LenDelta: 7})
	for _, s := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		require.NoError(t, s.PutAt(t.Context(), key, base, 10, 0))
		require.NoError(t, s.PutAt(t.Context(), key, delta, 20, 0))
		limits := v4ProjectionLimits{ScanRows: 1, Rows: 1, KeyBytes: 1024, Bytes: 1024}
		rows, _ := projectionPages(t, s, projectionHeader("m", "z", 5, 30), limits)
		require.Len(t, rows, 2)
		require.Equal(t, v4Value, rows[0].Kind)
		require.Equal(t, uint64(20), rows[0].OriginalTS)
		require.Equal(t, delta, rows[0].Payload)
		require.Equal(t, v4Absent, rows[1].Kind)
		// The first transfer retired the delta on the source. Its physical
		// version is still the mask when exporting the other route later.
		state := versionRetirementState{records: []compiledVersionRetirement{{record: VersionRetirement{StartKey: key, EndKey: PrefixScanEnd(key), CommitCeiling: 20}, match: func(_, v []byte) bool { return IsListMetaDeltaValue(v) }}}}
		switch source := s.(type) {
		case *pebbleStore:
			source.versionRetirement = state
		case *mvccStore:
			source.versionRetirement = state
		}
		rows, pages := projectionPages(t, s, projectionHeader("d", "m", 5, 30), limits)
		require.Len(t, rows, 2)
		require.Equal(t, v4Absent, rows[0].Kind)
		require.Nil(t, rows[0].Payload)
		require.Zero(t, rows[0].ExpireAt)
		require.Equal(t, uint64(20), rows[0].OriginalTS)
		require.Equal(t, v4Value, rows[1].Kind)
		require.Equal(t, base, rows[1].Payload)
		require.Equal(t, uint64(10), rows[1].OriginalTS)
		for _, page := range pages {
			require.False(t, bytes.Contains(page, delta))
		}
		rows, _ = projectionPages(t, s, projectionHeader("m", "z", 5, 30), limits)
		require.Equal(t, v4Absent, rows[0].Kind)
	}
}

func TestV4ProjectionCommonAnchorAndResume(t *testing.T) {
	ctx := t.Context()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	delta := MarshalListMetaDelta(ListMetaDelta{LenDelta: 1})
	limits := v4ProjectionLimits{ScanRows: 2, Rows: 1, KeyBytes: 512, Bytes: 512}
	var reference [][]byte
	for i, s := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		for _, ts := range []uint64{1, 3, 10} {
			require.NoError(t, s.PutAt(ctx, key, []byte("base"), ts, 0))
		}
		require.NoError(t, s.PutAt(ctx, key, delta, 20, 0))
		require.NoError(t, s.PutAt(ctx, key, []byte{}, 30, 35))
		require.NoError(t, s.DeleteAt(ctx, key, 40))
		require.NoError(t, s.PutAt(ctx, key, delta, 60, 0))
		if i == 2 {
			require.NoError(t, s.Compact(ctx, 12))
		}
		rows, pages := projectionPages(t, s, projectionHeader("d", "m", 12, 50), limits)
		require.Len(t, pages, 5) // four events and exhaustion
		first := &v4.Page{}
		require.NoError(t, testV4Codec.DecodePage(pages[0], first))
		require.Len(t, first.OrderedEvents.Events, 1)
		require.Equal(t, key, first.NextCursor.RawKey)
		require.Equal(t, uint64(40), first.NextCursor.OriginalTS)
		require.Len(t, rows, 4)
		for j, kind := range []v4.EventKind{v4Delete, v4Value, v4Absent, v4Value} {
			require.Equal(t, kind, rows[j].Kind)
			require.Equal(t, uint64(40-10*j), rows[j].OriginalTS)
		}
		require.Nil(t, rows[0].Payload)
		require.Equal(t, []byte{}, rows[1].Payload)
		require.Equal(t, uint64(35), rows[1].ExpireAt)
		if i == 0 {
			reference = pages
		} else {
			require.Equal(t, reference, pages)
		}
	}
}

func TestV4ProjectionBudgetsAndScope(t *testing.T) {
	ctx := t.Context()
	s := newMVCCStore()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	value := bytes.Repeat([]byte("v"), 160)
	for _, ts := range []uint64{10, 20} {
		require.NoError(t, s.PutAt(ctx, key, value, ts, 0))
	}
	h := projectionHeader("d", "m", 5, 20)
	p, err := newV4Projection(testV4Codec, h, nil)
	require.NoError(t, err)
	limits := v4ProjectionLimits{ScanRows: 10, Rows: 10, KeyBytes: 512, Bytes: 410}
	rows, pages := projectionPages(t, s, h, limits)
	require.Len(t, rows, 2)
	require.Len(t, pages, 2)
	limits.Bytes = 150
	page, err := p.page(ctx, s, 1, nil, limits)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	require.Nil(t, page)
	limits.Bytes = 1024
	limits.KeyBytes = len(key) - 1
	_, err = p.page(ctx, s, 1, nil, limits)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	_, err = p.page(ctx, s, 2, &v4.Cursor{RawKey: []byte("outside"), OriginalTS: 10}, limits)
	require.ErrorIs(t, err, ErrInvalidExportCursor)
	h.PhysicalStart = nil
	_, err = newV4Projection(testV4Codec, h, nil)
	require.ErrorIs(t, err, ErrMigrationOwnership)
}

func TestV4ProjectionSparseRange(t *testing.T) {
	ctx := t.Context()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	// These share the raw bracket but have neither interpretation in [w,z).
	other := LegacyListMetaDeltaKey([]byte("a"), 20, 0)
	delta := MarshalListMetaDelta(ListMetaDelta{LenDelta: 1})
	h := projectionHeader("w", "z", 12, 40)
	for _, s := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		for _, ts := range []uint64{2, 8, 20, 30} {
			require.NoError(t, s.PutAt(ctx, other, delta, ts, 0))
		}
		require.NoError(t, s.PutAt(ctx, key, delta, 35, 0))
		rows, pages := projectionPages(t, s, h, v4ProjectionLimits{ScanRows: 2, Rows: 10, KeyBytes: 1024, Bytes: 1024})
		require.Len(t, rows, 1)
		require.Equal(t, key, rows[0].RawKey)
		require.Equal(t, delta, rows[0].Payload)
		require.Len(t, pages, 1)
		first := &v4.Page{}
		require.NoError(t, testV4Codec.DecodePage(pages[0], first))
		require.True(t, first.Terminal)
		require.NotContains(t, string(pages[0]), string(other))
		require.NoError(t, s.Compact(ctx, 15))
		p, err := newV4Projection(testV4Codec, h, nil)
		require.NoError(t, err)
		_, err = p.page(ctx, s, 1, nil, v4ProjectionLimits{ScanRows: 2, Rows: 2, KeyBytes: 1024, Bytes: 1024})
		require.ErrorIs(t, err, ErrReadTSCompacted)
	}
}

// A future scoped history reader supplies this transition after selecting the
// source generation. No target namespace or serving path is needed here.
func TestV4ProjectionResolvedBarrier(t *testing.T) {
	p, err := newV4Projection(testV4Codec, projectionHeader("d", "m", 12, 40), nil)
	require.NoError(t, err)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	row := v4SourceVersion{MVCCVersion: MVCCVersion{Key: key, CommitTS: 20}, scopedAbsent: true}
	event, err := p.event(row, versionRetirementState{})
	require.NoError(t, err)
	require.Equal(t, v4Absent, event.Kind)
	require.Equal(t, uint64(20), event.OriginalTS)
	require.Nil(t, event.Payload)
	require.Zero(t, event.ExpireAt)
}
