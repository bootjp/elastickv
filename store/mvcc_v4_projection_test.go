package store

import (
	"bytes"
	"crypto/sha256"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type projectionTestStore interface {
	MVCCStore
	v4ProjectionSource
}

func projectionHeader(start, end string, floor, cut uint64) *pb.MigrationV4JobHeader {
	prefix := []byte(LegacyListMetaDeltaPrefix)
	return &pb.MigrationV4JobHeader{BracketId: 43, DescriptorDigest: make([]byte, sha256.Size), PhysicalStart: prefix, PhysicalEnd: PrefixScanEnd(prefix), RouteStart: []byte(start), RouteEnd: []byte(end), HistoryFloor: floor, FencedCut: cut}
}

func projectionPages(t *testing.T, s v4ProjectionSource, h *pb.MigrationV4JobHeader, limits v4ProjectionLimits) ([]*pb.MigrationV4Event, [][]byte) {
	t.Helper()
	p, err := newV4AliasProjection(h)
	require.NoError(t, err)
	var prior *pb.MigrationV4Cursor
	var events []*pb.MigrationV4Event
	var pages [][]byte
	for seq := uint64(1); seq <= 100; seq++ {
		page, err := p.page(t.Context(), s, seq, prior, limits)
		require.NoError(t, err)
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(page)
		require.NoError(t, err)
		require.LessOrEqual(t, len(raw), limits.Bytes)
		require.NoError(t, pb.UnmarshalMigrationV4(raw, &pb.MigrationV4Page{}))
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
		require.Equal(t, uint64(20), rows[0].OriginalTs)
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
		require.Equal(t, uint64(20), rows[0].OriginalTs)
		require.Equal(t, v4Value, rows[1].Kind)
		require.Equal(t, base, rows[1].Payload)
		require.Equal(t, uint64(10), rows[1].OriginalTs)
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
	limits := v4ProjectionLimits{ScanRows: 1, Rows: 4, KeyBytes: 512, Bytes: 512}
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
		require.Len(t, pages, 6) // future-only scan, four events, exhaustion
		first := &pb.MigrationV4Page{}
		require.NoError(t, proto.Unmarshal(pages[0], first))
		require.Empty(t, first.OrderedEvents.Events)
		require.Equal(t, key, first.NextCursor.RawKey)
		require.Equal(t, uint64(60), first.NextCursor.OriginalTs)
		require.Len(t, rows, 4)
		for j, kind := range []pb.MigrationV4EventKind{v4Delete, v4Value, v4Absent, v4Value} {
			require.Equal(t, kind, rows[j].Kind)
			require.Equal(t, uint64(40-10*j), rows[j].OriginalTs)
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
	p, err := newV4AliasProjection(h)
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
	_, err = p.page(ctx, s, 2, &pb.MigrationV4Cursor{RawKey: []byte("outside"), OriginalTs: 10}, limits)
	require.ErrorIs(t, err, ErrInvalidExportCursor)
	h.PhysicalStart = nil
	_, err = newV4AliasProjection(h)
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
		require.Len(t, pages, 3)
		first := &pb.MigrationV4Page{}
		require.NoError(t, proto.Unmarshal(pages[0], first))
		require.Empty(t, first.OrderedEvents.Events)
		require.Equal(t, other, first.NextCursor.RawKey)
		require.Equal(t, uint64(20), first.NextCursor.OriginalTs)
		require.NoError(t, s.Compact(ctx, 15))
		p, err := newV4AliasProjection(h)
		require.NoError(t, err)
		_, err = p.page(ctx, s, 1, nil, v4ProjectionLimits{ScanRows: 2, Rows: 2, KeyBytes: 1024, Bytes: 1024})
		require.ErrorIs(t, err, ErrReadTSCompacted)
	}
}

// A future scoped history reader supplies this transition after selecting the
// source generation. No target namespace or serving path is needed here.
func TestV4ProjectionResolvedBarrier(t *testing.T) {
	p, err := newV4AliasProjection(projectionHeader("d", "m", 12, 40))
	require.NoError(t, err)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	row := v4SourceVersion{MVCCVersion: MVCCVersion{Key: key, CommitTS: 20}, scopedAbsent: true}
	event, err := p.event(row, versionRetirementState{})
	require.NoError(t, err)
	require.Equal(t, v4Absent, event.Kind)
	require.Equal(t, uint64(20), event.OriginalTs)
	require.Nil(t, event.Payload)
	require.Zero(t, event.ExpireAt)
}
