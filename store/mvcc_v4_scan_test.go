package store

import (
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/kv/migrationwire"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4SourceTerminalWithoutCursor(t *testing.T) {
	src := newMVCCStore()
	ctx := t.Context()
	p := &v4AliasProjection{codec: migrationwire.Codec{}, cut: 30, floor: 5,
		selectKey: func([]byte) (bool, error) { return true, nil }}
	require.NoError(t, src.PutAt(ctx, []byte("long-last-key"), []byte("value"), 10, 0))
	limits := MigrationV4PageLimits{Rows: 2, ScanRows: 2, KeyBytes: 64, Bytes: 512}
	page, err := p.page(ctx, src, 1, nil, limits)
	require.NoError(t, err)
	require.True(t, page.Terminal)
	require.Len(t, page.OrderedEvents.Events, 1)
	limits.Bytes = p.codec.PageSize(page)
	limits.Rows = 1
	exact, err := p.page(ctx, src, 1, nil, limits)
	require.NoError(t, err)
	require.Equal(t, page, exact)
	limits.Bytes--
	_, err = p.page(ctx, src, 1, nil, limits)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	limits.Bytes++
	require.NoError(t, src.PutAt(ctx, []byte("z"), []byte("next"), 11, 0))
	_, err = p.page(ctx, src, 1, nil, limits)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
}

func TestV4ScanEvidence(t *testing.T) {
	s := &v4Staging{v4AliasProjection: &v4AliasProjection{
		codec: migrationwire.Codec{}, cut: 30, floor: 5,
		selectKey: func(key []byte) (bool, error) { return string(key) != "skip", nil },
	}}
	check := func(p *v4.Page, skipped []*v4.Cursor, rows, keys, trim int) error {
		p.Sequence = 1
		p.HeaderDigest = s.headerDigest[:]
		body, err := s.codec.EncodeEvents(p.OrderedEvents)
		require.NoError(t, err)
		digest := sha256.Sum256(body)
		p.EventDigest = digest[:]
		raw, err := s.codec.EncodePage(p)
		require.NoError(t, err)
		limits := MigrationV4PageLimits{Rows: 1, ScanRows: rows, KeyBytes: keys, Bytes: len(raw) - trim}
		decoded, err := s.decodeIncomingPage(raw, sha256.Sum256(raw), limits)
		if err != nil {
			return err
		}
		return s.verifyScanPositions(decoded, MigrationV4PageEvidence{Skipped: skipped}, limits)
	}
	c := &v4.Cursor{RawKey: []byte("skip"), OriginalTS: 10}
	p := &v4.Page{NextCursor: c, OrderedEvents: &v4.Events{}}
	require.NoError(t, check(p, []*v4.Cursor{c}, 1, 4, 0))
	require.ErrorIs(t, check(p, nil, 1, 4, 0), errV4Stream)
	require.ErrorIs(t, check(p, []*v4.Cursor{{RawKey: []byte("a"), OriginalTS: 10}, c}, 2, 5, 0), errV4Stream)
	require.ErrorIs(t, check(p, []*v4.Cursor{c, c}, 1, 8, 0), ErrInvalidExportBudget)
	require.ErrorIs(t, check(p, []*v4.Cursor{c, c}, 2, 8, 0), errV4Stream)
	p.Terminal, p.NextCursor = true, nil
	p.OrderedEvents.Events = []*v4.Event{{OriginalTS: 10, Kind: v4.Value, Payload: []byte("value")}}
	require.NoError(t, check(p, nil, 1, 1, 0))
	require.ErrorIs(t, check(p, nil, 1, 1, 1), ErrInvalidExportBudget)
	require.ErrorIs(t, check(p, []*v4.Cursor{c}, 2, 3, 0), ErrInvalidExportBudget)
	require.NoError(t, check(p, []*v4.Cursor{c}, 2, 4, 0))
}

func TestV4SharedLegacyListSkipEvidence(t *testing.T) {
	key := LegacyListMetaDeltaKey([]byte("z"), 9, 0)
	cursor := &v4.Cursor{RawKey: key, OriginalTS: 9}
	page := &v4.Page{NextCursor: cursor, OrderedEvents: &v4.Events{}}
	limits := MigrationV4PageLimits{ScanRows: 1, KeyBytes: len(key)}
	for _, tc := range []struct {
		name, start, end string
		owned, outside   MigrationV4SkippedKind
	}{
		{"base owned", "d", "e", MigrationV4SkipBaseValue, MigrationV4SkipDeltaValue},
		{"delta owned", "z", "{", MigrationV4SkipDeltaValue, MigrationV4SkipBaseValue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &v4Staging{v4AliasProjection: &v4AliasProjection{
				start: []byte(LegacyListMetaDeltaPrefix), end: PrefixScanEnd([]byte(LegacyListMetaDeltaPrefix)),
				routeStart: []byte(tc.start), routeEnd: []byte(tc.end), floor: 5, cut: 30,
			}}
			check := func(kinds []MigrationV4SkippedKind) error {
				return s.verifyScanPositions(page, MigrationV4PageEvidence{
					Skipped: []*v4.Cursor{cursor}, SkippedKinds: kinds,
				}, limits)
			}
			require.NoError(t, check([]MigrationV4SkippedKind{tc.outside}))
			for _, kinds := range [][]MigrationV4SkippedKind{
				nil, {}, {MigrationV4SkipUnspecified}, {tc.owned}, {MigrationV4SkipTombstone},
				{tc.outside, tc.outside},
			} {
				require.ErrorIs(t, check(kinds), errV4Stream, "kinds %v", kinds)
			}
		})
	}
}
