package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// V4ExportPage is one bounded read of the fenced source. Its evidence and
// canonical bytes must be committed by the source before transfer.
type V4ExportPage struct {
	Page       v4.Page
	Canonical  []byte
	Evidence   MigrationV4PageEvidence
	Generation GenerationCapacity
}

func (s *pebbleStore) PlanV4ExportPage(ctx context.Context, codec v4.Codec, local MigrationV4BracketProjection,
	hold MVCCHistoryHold, limits MigrationV4PageLimits, seq uint64, prior *v4.Cursor,
) (V4ExportPage, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	projection, err := newV4Projection(codec, local.Header, &local)
	if err != nil {
		return V4ExportPage{}, err
	}
	if err := s.checkV4ExportHold(local.Header, hold); err != nil {
		return V4ExportPage{}, err
	}
	if !validV4ExportProfile(limits) || !validV4ExportPosition(seq, prior) || !projection.containsCursor(prior) {
		return V4ExportPage{}, ErrInvalidExportBudget
	}
	return s.collectV4ExportPage(ctx, projection, limits, seq, prior)
}

func validV4ExportProfile(limits MigrationV4PageLimits) bool {
	return limits.valid() && limits.ScanRows <= maxSnapshotVersionCount &&
		limits.KeyBytes <= maxSnapshotValueSize && limits.Bytes <= maxSnapshotValueSize
}

func validV4ExportPosition(seq uint64, prior *v4.Cursor) bool {
	return seq != 0 && seq != math.MaxUint64 && (prior == nil) == (seq == 1)
}

func (s *pebbleStore) checkV4ExportHold(h *v4.JobHeader, hold MVCCHistoryHold) error {
	state, found, err := s.readMVCCHistoryHold()
	if err != nil {
		return err
	}
	if !found || !state.Hold.samePreparation(hold) || state.Hold.Floor != hold.Floor || !matchesV4ExportHold(h, hold) {
		return ErrMigrationOwnership
	}
	return nil
}

func matchesV4ExportHold(h *v4.JobHeader, hold MVCCHistoryHold) bool {
	return hold.Floor != 0 && h.HistoryFloor == hold.Floor && h.SourceGroupID == hold.Source.SourceGroupID &&
		h.JobID == hold.Source.JobID && h.SourceConfigurationIndex == hold.ConfigurationIndex &&
		bytes.Equal(h.RouteStart, hold.Start) && bytes.Equal(h.RouteEnd, hold.End)
}

type v4ExportPageBuilder struct {
	V4ExportPage
	projection *v4AliasProjection
	limits     MigrationV4PageLimits
	next       *v4.Cursor
	positions  int
	keyBytes   int
	eventBytes int
}

func (s *pebbleStore) collectV4ExportPage(ctx context.Context, p *v4AliasProjection, limits MigrationV4PageLimits,
	seq uint64, prior *v4.Cursor,
) (V4ExportPage, error) {
	var cursor []byte
	if prior != nil {
		cursor = pebbleMemComparableKeys.encodeExportCursor(prior.RawKey, prior.OriginalTS, exportCursorTagEmitted)
	}
	// Bound metadata skips and legacy prefix seeks even when they emit no
	// logical version. Examined logical versions have their separate cap.
	const legacyPrefixProbes, seeksPerRow, boundarySeeks = 2, 4, 2
	lookups := legacyPrefixProbes*limits.KeyBytes + seeksPerRow*limits.ScanRows + boundarySeeks
	bounds := historyPlanBounds{maxRows: limits.ScanRows, maxBytes: lenAsUint64(limits.Bytes), cut: p.cut, lookups: &lookups, skipPeerLocalBlobs: true}
	b := v4ExportPageBuilder{projection: p, limits: limits}
	b.Page = v4.Page{HeaderDigest: p.headerDigest[:], Sequence: seq, PriorCursor: prior,
		EventDigest: make([]byte, sha256.Size), OrderedEvents: &v4.Events{}}
	done, err := s.walkHistoryVersions(ctx, p.start, p.end, cursor, &bounds, b.visit)
	if err != nil {
		return V4ExportPage{}, err
	}
	return b.finish(done)
}

func (b *v4ExportPageBuilder) visit(row MVCCVersion) (nextKey, stop bool, err error) {
	p := b.projection
	if prior := b.Page.PriorCursor; prior != nil && prior.OriginalTS <= p.floor && bytes.Equal(prior.RawKey, row.Key) {
		return true, false, nil // The prior page already visited this key's retained anchor.
	}
	if !p.containsPosition(row.Key) {
		return false, false, ErrMigrationOwnership
	}
	event, err := p.projectV4ExportRow(row)
	if err != nil {
		return false, false, err
	}
	at := &v4.Cursor{RawKey: row.Key, OriginalTS: row.CommitTS}
	if !b.fits(at, event) {
		if b.positions == 0 {
			return false, false, ErrInvalidExportBudget
		}
		return false, true, nil
	}
	return row.CommitTS <= p.floor, false, b.append(at, event)
}

func (p *v4AliasProjection) projectV4ExportRow(row MVCCVersion) (*v4.Event, error) {
	base, delta, err := p.selectedRoutes(row.Key, row.CommitTS)
	if err != nil {
		return nil, err
	}
	if !base && !delta {
		return nil, nil
	}
	event := &v4.Event{RawKey: row.Key, OriginalTS: row.CommitTS, Kind: v4.Delete}
	if row.Tombstone {
		return event, nil
	}
	isDelta := IsListMetaDeltaValue(row.Value)
	if isDelta && !delta || !isDelta && !base {
		// An overwrite with the other alias makes the selected alias absent
		// from this timestamp onward, even if an older selected value exists.
		event.Kind = v4.Absent
		return event, nil
	}
	event.Kind, event.Payload, event.ExpireAt = v4.Value, row.Value, row.ExpireAt
	if event.Payload == nil {
		event.Payload = []byte{}
	}
	return event, nil
}

func (b *v4ExportPageBuilder) fits(at *v4.Cursor, event *v4.Event) bool {
	if b.positions == b.limits.ScanRows || len(at.RawKey) > b.limits.KeyBytes-b.keyBytes {
		return false
	}
	eventBytes := b.eventBytes
	if event != nil {
		if len(b.Page.OrderedEvents.Events) == b.limits.Rows {
			return false
		}
		eventBytes += b.projection.codec.EventSize(event)
	}
	opening := b.Page
	opening.OrderedEvents = &v4.Events{}
	opening.NextCursor = at
	successor := opening
	successor.PriorCursor, successor.NextCursor = at, nil
	successor.Sequence++
	successor.Terminal = true
	// Reserve the cursor on a nonterminal page, including the empty
	// successor needed if there are no further positions.
	return b.projection.codec.PageSize(&opening)+eventBytes+
		b.projection.codec.EventsPrefixGrowth(lenAsUint64(eventBytes)) <= b.limits.Bytes &&
		b.projection.codec.PageSize(&successor) <= b.limits.Bytes
}

func (b *v4ExportPageBuilder) append(at *v4.Cursor, event *v4.Event) error {
	b.next = at
	b.positions++
	b.keyBytes += len(at.RawKey)
	if event == nil {
		b.Evidence.Skipped = append(b.Evidence.Skipped, at)
		return nil
	}
	b.eventBytes += b.projection.codec.EventSize(event)
	b.Page.OrderedEvents.Events = append(b.Page.OrderedEvents.Events, event)
	transfer := MigrationV4Transfer{job: &v4Staging{v4AliasProjection: b.projection}}
	key, value, err := transfer.rowRecord(event)
	if err != nil {
		return err
	}
	b.Generation.Rows++
	b.Generation.Bytes += uint64(len(key) + len(value) + v4ControlFieldPairBytes)
	return nil
}

func (b *v4ExportPageBuilder) finish(done bool) (V4ExportPage, error) {
	p := b.projection
	b.Page.Terminal = done
	if !done {
		if b.next == nil {
			return V4ExportPage{}, ErrInvalidExportBudget
		}
		b.Page.NextCursor = b.next
	}
	raw, err := p.codec.EncodeEvents(b.Page.OrderedEvents)
	if err != nil {
		return V4ExportPage{}, errors.WithStack(err)
	}
	digest := sha256.Sum256(raw)
	b.Page.EventDigest = digest[:]
	b.Canonical, err = p.codec.EncodePage(&b.Page)
	if err != nil {
		return V4ExportPage{}, errors.WithStack(err)
	}
	if len(b.Canonical) > b.limits.Bytes {
		return V4ExportPage{}, ErrInvalidExportBudget
	}
	if err := p.validateProjectedPage(&b.Page); err != nil {
		return V4ExportPage{}, err
	}
	b.Evidence.Digest = sha256.Sum256(b.Canonical)
	validation := &v4Staging{v4AliasProjection: p}
	if err := validation.verifyScanPositions(&b.Page, b.Evidence, b.limits); err != nil {
		return V4ExportPage{}, err
	}
	return b.V4ExportPage, nil
}
