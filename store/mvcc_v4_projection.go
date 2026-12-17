package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sort"

	"github.com/bootjp/elastickv/internal/s3keys"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	v4Value  = v4.Value
	v4Delete = v4.Delete
	v4Absent = v4.Absent
)

// MigrationV4BracketProjection binds a participant's locally derived catalog
// selector to its exact header. The alias uses value-dependent routing in the
// store. All other export brackets require SelectKey on both participants.
type MigrationV4BracketProjection struct {
	Header    *v4.JobHeader
	SelectKey func([]byte) (bool, error)
}

const v4LegacyAliasBracket = 43 // distribution.MigrationFamilyLegacyListMetaDelta

// v4AliasProjection also carries the planner selector for ordinary brackets.
type v4AliasProjection struct {
	codec                            v4.Codec
	start, end, routeStart, routeEnd []byte
	floor, cut                       uint64
	headerDigest                     [sha256.Size]byte
	selectKey                        func([]byte) (bool, error)
}

func newV4Projection(codec v4.Codec, h *v4.JobHeader, local *MigrationV4BracketProjection) (*v4AliasProjection, error) {
	if !validV4ProjectionScope(h) {
		return nil, ErrMigrationOwnership
	}
	if local != nil && !codec.EqualJobHeaders(local.Header, h) {
		return nil, ErrMigrationOwnership
	}
	selectKey, err := local.selector(h)
	if err != nil {
		return nil, err
	}
	wire, err := codec.EncodeJobHeader(h)
	if err != nil {
		return nil, errors.Wrap(err, "marshal projection header")
	}
	return &v4AliasProjection{codec: codec, start: bytes.Clone(h.PhysicalStart), end: bytes.Clone(h.PhysicalEnd), selectKey: selectKey,
		routeStart: bytes.Clone(h.RouteStart), routeEnd: bytes.Clone(h.RouteEnd),
		floor: h.HistoryFloor, cut: h.FencedCut, headerDigest: sha256.Sum256(wire)}, nil
}

func validV4ProjectionScope(h *v4.JobHeader) bool {
	return h != nil && len(h.DescriptorDigest) == sha256.Size && h.HistoryFloor > 0 && h.HistoryFloor <= h.FencedCut &&
		(len(h.RouteEnd) == 0 || bytes.Compare(h.RouteStart, h.RouteEnd) < 0)
}

func (local *MigrationV4BracketProjection) selector(h *v4.JobHeader) (func([]byte) (bool, error), error) {
	if h.BracketID == v4LegacyAliasBracket {
		start := []byte(LegacyListMetaDeltaPrefix)
		if !bytes.Equal(h.PhysicalStart, start) || !bytes.Equal(h.PhysicalEnd, PrefixScanEnd(start)) || local != nil && local.SelectKey != nil {
			return nil, ErrMigrationOwnership
		}
		return nil, nil
	}
	if local == nil || local.SelectKey == nil {
		return nil, ErrMigrationOwnership
	}
	return local.SelectKey, nil
}

func (p *v4AliasProjection) owns(key []byte) bool {
	return key != nil && bytes.Compare(key, p.routeStart) >= 0 && (len(p.routeEnd) == 0 || bytes.Compare(key, p.routeEnd) < 0)
}

// A scoped source must resolve the active generation for the descriptor
// before yielding rows. A resolved absence is an original transition in
// that view. It has no physical value to classify or predecessor to reveal.
type v4SourceVersion struct {
	MVCCVersion
	scopedAbsent bool
}

func (p *v4AliasProjection) aliases(key []byte, ts uint64) (baseOwned, deltaOwned bool) {
	delta := ExtractLegacyListUserKeyFromDelta(key)
	if delta == nil || ts > p.cut {
		return false, false
	}
	return p.owns(ExtractListUserKey(key)), p.owns(delta)
}

// A tombstone applies to both interpretations. A non-tombstone empty value
// belongs to the base interpretation, even if the decoder returned nil bytes.
func (p *v4AliasProjection) event(row v4SourceVersion, state versionRetirementState) (*v4.Event, error) {
	baseOwned, deltaOwned, err := p.selectedRoutes(row.Key, row.CommitTS)
	if err != nil {
		return nil, err
	}
	if !baseOwned && !deltaOwned {
		return nil, nil
	}
	e := &v4.Event{RawKey: row.Key, OriginalTS: row.CommitTS, Kind: v4Absent}
	if row.scopedAbsent {
		return e, nil
	}
	retired, err := state.retired(row.Key, row.Value, row.CommitTS, row.adoptionEpoch)
	if err != nil {
		return nil, err
	}
	if retired {
		return e, nil
	}
	if row.Tombstone {
		e.Kind = v4Delete
		return e, nil
	}
	setV4Value(e, row, baseOwned, deltaOwned)
	return e, nil
}

func (p *v4AliasProjection) selectedRoutes(key []byte, ts uint64) (base, delta bool, err error) {
	if ts > p.cut || !p.containsPosition(key) {
		return false, false, nil
	}
	// A receipt key stores SHA256(primary), not a route key. Neither
	// selecting it by digest nor silently skipping it proves ownership.
	if bytes.HasPrefix(key, []byte("!txn|meta|attempt|")) {
		return false, false, errors.Wrap(ErrMigrationOwnership, "transaction attempt receipt requires verified primary mapping")
	}
	if p.selectKey == nil {
		base, delta = p.aliases(key, ts)
		return base, delta, nil
	}
	owned, err := p.selectKey(key)
	// Ordinary rows have the same owner for every payload.
	return owned, owned, err
}

func (p *v4AliasProjection) acceptsEvent(e *v4.Event) bool {
	base, delta, err := p.selectedRoutes(e.RawKey, e.OriginalTS)
	if err != nil {
		return false
	}
	if e.Kind != v4Value {
		return base || delta
	}
	if IsListMetaDeltaValue(e.Payload) {
		return delta
	}
	return base
}

func (p *v4AliasProjection) containsPosition(key []byte) bool {
	return bytes.Compare(key, p.start) >= 0 && !pastScanEnd(key, p.end) &&
		!bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix)) && !bytes.HasPrefix(key, []byte(RedisKeyIndexPrefix))
}

// The canonical decoder has already checked ordering, event payloads, and
// cursor presence. Both new pages and durable pages must agree with this
// participant's physical interval, route ownership and retained anchor.
func (p *v4AliasProjection) validateProjectedPage(page *v4.Page) error {
	if !bytes.Equal(page.HeaderDigest, p.headerDigest[:]) {
		return errV4Stream
	}
	if !p.containsCursor(page.PriorCursor) || !p.containsCursor(page.NextCursor) {
		return errV4Stream
	}
	return p.validateProjectedEvents(page)
}

func (p *v4AliasProjection) containsCursor(c *v4.Cursor) bool {
	if c == nil {
		return true
	}
	return c.OriginalTS != 0 && c.OriginalTS <= p.cut && p.containsPosition(c.RawKey)
}

func (p *v4AliasProjection) validateProjectedEvents(page *v4.Page) error {
	prior := page.PriorCursor
	for _, e := range page.OrderedEvents.Events {
		if !p.acceptsEvent(e) || prior != nil && bytes.Equal(e.RawKey, prior.RawKey) && prior.OriginalTS <= p.floor {
			return errV4Stream
		}
		prior = &v4.Cursor{RawKey: e.RawKey, OriginalTS: e.OriginalTS}
	}
	return nil
}

func setV4Value(e *v4.Event, row v4SourceVersion, baseOwned, deltaOwned bool) {
	value := row.Value
	if value == nil {
		value = []byte{}
	}
	isDelta := IsListMetaDeltaValue(value)
	if (isDelta && deltaOwned) || (!isDelta && baseOwned) {
		e.Kind = v4Value
		e.Payload = value
		e.ExpireAt = row.ExpireAt
	}
}

// MigrationV4PageLimits bounds one transfer page. ScanRows and KeyBytes bound
// the replicated history scan, including positions discarded by the selector.
// Bytes limits the complete encoded page.
type MigrationV4PageLimits struct{ ScanRows, Rows, KeyBytes, Bytes int }

func (l MigrationV4PageLimits) valid() bool {
	return l.ScanRows > 0 && l.Rows > 0 && l.KeyBytes > 0 && l.Bytes > 0
}

type v4ProjectionLimits = MigrationV4PageLimits

type v4ProjectionVisit func(v4SourceVersion, versionRetirementState) (nextKey, stop bool, err error)
type v4ProjectionSource interface {
	walkV4Projection(context.Context, *v4AliasProjection, []byte, []byte, v4ProjectionVisit) (bool, error)
}

func (p *v4AliasProjection) page(ctx context.Context, source v4ProjectionSource, seq uint64, prior *v4.Cursor, limits v4ProjectionLimits) (*v4.Page, error) {
	if !limits.valid() {
		return nil, ErrInvalidExportBudget
	}
	if seq == 0 || (seq == 1) != (prior == nil) {
		return nil, ErrInvalidExportCursor
	}
	if len(prior.Key()) > limits.KeyBytes {
		return nil, ErrInvalidExportBudget
	}
	start, cursor, err := p.pageStart(prior)
	if err != nil {
		return nil, err
	}
	page := &v4.Page{Sequence: seq, PriorCursor: prior.Clone(), HeaderDigest: bytes.Clone(p.headerDigest[:]), EventDigest: make([]byte, sha256.Size), OrderedEvents: &v4.Events{}}
	// The empty envelope already includes the events field and a one-byte
	// length. Add the nested event bytes and the change in that length prefix.
	builder := v4PageBuilder{projection: p, page: page, limits: limits, envelope: p.codec.PageSize(page)}
	done, err := source.walkV4Projection(ctx, p, start, cursor, builder.visit)
	if err != nil {
		return nil, err
	}
	if done {
		page.NextCursor = nil
		page.Terminal = true
	}
	if p.codec.PageSize(page) > limits.Bytes {
		return nil, ErrInvalidExportBudget
	}
	wire, err := p.codec.EncodeEvents(page.OrderedEvents)
	if err != nil {
		return nil, errors.Wrap(err, "marshal projection events")
	}
	digest := sha256.Sum256(wire)
	page.EventDigest = digest[:]
	return page, nil
}

func (s *pebbleStore) walkV4Projection(ctx context.Context, p *v4AliasProjection, start, cursor []byte, visit v4ProjectionVisit) (bool, error) {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil {
		s.applyMu.Lock()
		defer s.applyMu.Unlock()
	} else if v4IndexedScope(ctx, s) == nil {
		return false, ErrRaftControlScopeRequired
	}
	if err := s.lockOpenDB(); err != nil {
		return false, err
	}
	defer s.dbMu.RUnlock()
	if scope != nil && scope.db != s.db {
		return false, ErrRaftEntryStoreSwapped
	}
	if readTSCompacted(p.floor, s.effectiveMinRetainedTS()) {
		return false, ErrReadTSCompacted
	}
	if err := s.checkMVCCReclamationScan(ctx, start, p.end); err != nil {
		return false, err
	}
	state := s.versionRetirementFor(ctx)
	reader := s.raftEntryReader(ctx)
	return walkV4ReplicatedRanges(start, p.end, cursor, func(lo, hi, resume []byte) (bool, error) {
		return s.walkHistoryVersionsWith(ctx, reader, lo, hi, resume, nil, func(row MVCCVersion) (bool, bool, error) {
			// A reclaimed replica has neither the marker nor its predecessors.
			// Skip both before the page builder accounts for this position.
			retired, err := s.v4RetiredMarker(reader, row, p.floor)
			if err != nil || retired {
				return retired, false, err
			}
			return visit(v4SourceVersion{MVCCVersion: row}, state)
		})
	})
}

// Reclamation removes the certified marker and all its predecessors.
// Inspect the exact indexed value because the generic history reader strips
// tombstone payloads. An ordinary DELETE at the same position remains an event.
func (s *pebbleStore) v4RetiredMarker(reader pebble.Reader, row MVCCVersion, floor uint64) (bool, error) {
	if !row.Tombstone || row.ExpireAt != 0 || row.CommitTS > floor {
		return false, nil
	}
	redis := IsRedisFenceKey(row.Key)
	if !redis && !IsTxnDecisionGCCandidate(InternalRecordTombstone{Key: row.Key, CommitTS: row.CommitTS}, floor) {
		return false, nil
	}
	key := s.keys.point(row.Key, row.CommitTS)
	raw, closer, err := reader.Get(key)
	if err != nil {
		return false, errors.Wrap(err, "read retirement marker")
	}
	defer closer.Close()
	value, err := decodeValueView(raw)
	if err != nil {
		return false, err
	}
	if redis {
		return s.redisFenceValueMatches(key, value, true)
	}
	plain, err := s.decryptForKey(key, value, value.Value)
	return validTxnDecisionValue(row.Key, plain, row.CommitTS, true), err
}

func (s *mvccStore) walkV4Projection(ctx context.Context, p *v4AliasProjection, start, cursor []byte, visit v4ProjectionVisit) (bool, error) {
	if scope := s.memoryEntryScope(ctx); scope != nil {
		if v4IndexedScope(ctx, s) == nil {
			return false, ErrRaftControlScopeRequired
		}
		s = scope.staged
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if readTSCompacted(p.floor, s.minRetainedTS) {
		return false, ErrReadTSCompacted
	}
	return walkV4ReplicatedRanges(start, p.end, cursor, func(lo, hi, resume []byte) (bool, error) {
		pos, err := decodeMVCCHistoryCursor(resume)
		if err != nil {
			return false, err
		}
		return s.walkV4Keys(ctx, lo, hi, pos, visit)
	})
}

// Seek past replica-local namespaces in key order before charging the scan.
func walkV4ReplicatedRanges(start, end, cursor []byte, walk func([]byte, []byte, []byte) (bool, error)) (bool, error) {
	for _, local := range []string{s3keys.ChunkBlobPrefix, RedisKeyIndexPrefix} {
		prefix := []byte(local)
		if pastScanEnd(prefix, end) {
			break
		}
		after := PrefixScanEnd(prefix)
		if bytes.Compare(start, after) >= 0 {
			continue
		}
		if bytes.Compare(start, prefix) < 0 {
			if done, err := walk(start, prefix, cursor); err != nil || !done {
				return done, err
			}
		}
		if pastScanEnd(after, end) {
			return true, nil
		}
		start, cursor = after, nil
	}
	return walk(start, end, cursor)
}

func (s *mvccStore) walkV4Keys(ctx context.Context, start, end []byte, pos exportCursorPosition, visit v4ProjectionVisit) (bool, error) {
	// Indexed entries keep changes in an unordered map. Bound the work of
	// sorting that map and merge it with seeks in the published tree.
	const maxOverlayKeys = 1024
	if len(s.entryOverlay) > maxOverlayKeys {
		return false, ErrInvalidExportBudget
	}
	if pos.hasKey {
		start = pos.key
	}
	cursor := s.v4MemoryKeys(start, end)
	for key, value := range cursor {
		if err := ctx.Err(); err != nil {
			return false, errors.Wrap(err, "walk projection keys")
		}
		versions, _ := value.([]VersionedValue)
		if v4ControlSlot(key, versions) {
			continue
		}
		if len(versions) == 0 || versions[len(versions)-1].TS == 0 {
			return false, errors.Wrap(errV4Stream, "invalid memory projection versions")
		}
		stop, err := s.visitV4Versions(ctx, key, versions, pos, visit)
		if stop || err != nil {
			return false, err
		}
	}
	return true, errors.Wrap(ctx.Err(), "walk memory projection")
}

func v4ControlSlot(key []byte, versions []VersionedValue) bool {
	return len(versions) == 1 && versions[0].TS == 0 && !versions[0].Tombstone && versions[0].ExpireAt == 0 &&
		IsReplicatedControlKey(key) && len(key) > len(ReplicatedControlPrefix)
}

// v4MemoryKeys merges range-local overlay keys with ordered base-tree seeks.
// Each overlay key shadows the base key, including when the entry removed it.
func (s *mvccStore) v4MemoryKeys(start, end []byte) func(func([]byte, any) bool) {
	overlay := s.v4MemoryOverlayKeys(start, end)
	return func(yield func([]byte, any) bool) {
		lower, remaining := start, overlay
		for {
			rawKey, value := s.tree.Ceiling(lower)
			key, _ := rawKey.([]byte) // The memory tree stores byte-slice keys.
			if len(remaining) > 0 && (key == nil || remaining[0] <= string(key)) {
				key := []byte(remaining[0])
				change := s.entryOverlay[remaining[0]]
				remaining = remaining[1:]
				keyEnd := append(bytes.Clone(key), 0)
				if !change.removed && !yield(key, change.versions) {
					return
				}
				lower = keyEnd
				continue
			}
			if key == nil || pastScanEnd(key, end) || !yield(key, value) {
				return
			}
			lower = append(bytes.Clone(key), 0)
		}
	}
}

func (s *mvccStore) v4MemoryOverlayKeys(start, end []byte) []string {
	overlay := make([]string, 0, len(s.entryOverlay))
	lower, upper := string(start), string(end)
	for key := range s.entryOverlay {
		if key >= lower && (upper == "" || key < upper) {
			overlay = append(overlay, key)
		}
	}
	sort.Strings(overlay)
	return overlay
}

func (p *v4AliasProjection) pageStart(prior *v4.Cursor) ([]byte, []byte, error) {
	start := p.start
	var cursor []byte
	if prior != nil {
		if prior.OriginalTS == 0 || !p.containsCursor(prior) {
			return nil, nil, ErrInvalidExportCursor
		}
		cursor = pebbleMemComparableKeys.encodeExportCursor(prior.RawKey, prior.OriginalTS, exportCursorTagEmitted)
		if err := ValidateMVCCHistoryCursorForRange(cursor, start, p.end); err != nil {
			return nil, nil, err
		}
		start = prior.RawKey
		if prior.OriginalTS <= p.floor {
			// The anchor finished this key, regardless of surplus predecessors.
			start = append(bytes.Clone(prior.RawKey), 0)
			cursor = nil
		}
	}
	return start, cursor, nil
}

type v4PageBuilder struct {
	projection                               *v4AliasProjection
	page                                     *v4.Page
	limits                                   v4ProjectionLimits
	scannedKeyBytes                          int
	terminalOnly                             bool
	envelope, scanned, keyBytes, eventsBytes int
}

func (b *v4PageBuilder) fits(added int, next *v4.Cursor) bool {
	if added < 0 || added > b.limits.Bytes-b.eventsBytes || len(next.RawKey) > b.limits.KeyBytes-b.keyBytes {
		return false
	}
	size := b.eventsBytes + added
	if size < 0 {
		return false
	}
	remaining := b.limits.Bytes - size
	prefixGrowth := b.projection.codec.EventsPrefixGrowth(uint64(size))
	if b.envelope > remaining || prefixGrowth > remaining-b.envelope {
		return false
	}
	return b.projection.codec.PageSize(&v4.Page{NextCursor: next}) <= remaining-b.envelope-prefixGrowth
}

func (b *v4PageBuilder) advances(row v4SourceVersion) bool {
	prev := b.page.NextCursor
	if prev == nil {
		prev = b.page.PriorCursor
	}
	if prev == nil {
		return row.CommitTS != 0
	}
	return row.CommitTS != 0 && v4PositionBefore(prev.Key(), prev.Timestamp(), row.Key, row.CommitTS) &&
		(!bytes.Equal(prev.Key(), row.Key) || prev.Timestamp() > b.projection.floor)
}

func (b *v4PageBuilder) visit(row v4SourceVersion, state versionRetirementState) (bool, bool, error) {
	// Only emitted positions are reproducible from the durable held route.
	// If a sparse scan cannot finish within the job's fixed profile, further
	// progress requires a durable route index or a new job with a larger budget.
	if b.scanned >= b.limits.ScanRows {
		return false, false, errors.Wrap(ErrInvalidExportBudget, "source scan exhausted before canonical page boundary")
	}
	b.scanned++
	if err := b.chargeScannedKey(row.Key); err != nil {
		return false, false, err
	}
	if !b.advances(row) {
		return false, false, errV4Stream
	}
	event, err := b.projection.event(row, state)
	if err != nil {
		return false, false, err
	}
	if event == nil {
		// Below the cut, neither interpretation owns this key at any version.
		return row.CommitTS <= b.projection.cut, false, nil
	}
	return b.emit(event)
}

func (b *v4PageBuilder) chargeScannedKey(key []byte) error {
	if len(key) > b.limits.KeyBytes-b.scannedKeyBytes {
		return errors.Wrap(ErrInvalidExportBudget, "source scan exhausted key bytes before canonical page boundary")
	}
	b.scannedKeyBytes += len(key)
	return nil
}

func (b *v4PageBuilder) emit(event *v4.Event) (bool, bool, error) {
	if b.terminalOnly {
		return false, false, ErrInvalidExportBudget
	}
	next := &v4.Cursor{RawKey: event.RawKey, OriginalTS: event.OriginalTS}
	added := b.projection.codec.EventSize(event)
	if !b.fits(added, next) {
		if b.page.NextCursor != nil {
			return false, true, nil
		}
		// A lone event can still fit without the continuation cursor.
		// Require actual exhaustion; page() checks the final encoded size.
		if added < 0 || added > b.limits.Bytes {
			return false, false, ErrInvalidExportBudget
		}
		b.terminalOnly = true
	}
	event.RawKey = bytes.Clone(event.RawKey)
	next.RawKey = event.RawKey
	event.Payload = bytes.Clone(event.Payload)
	b.page.OrderedEvents.Events = append(b.page.OrderedEvents.Events, event)
	b.keyBytes += len(event.RawKey)
	b.eventsBytes += added
	b.page.NextCursor = next
	full := len(b.page.OrderedEvents.Events) == min(b.limits.Rows, b.limits.ScanRows)
	return event.OriginalTS <= b.projection.floor, full && !b.terminalOnly, nil
}

func (s *mvccStore) visitV4Versions(ctx context.Context, key []byte, versions []VersionedValue, pos exportCursorPosition, visit v4ProjectionVisit) (bool, error) {
	n := len(versions)
	if pos.hasKey && bytes.Equal(pos.key, key) {
		n = sort.Search(n, func(i int) bool { return versions[i].TS >= pos.commitTS })
	}
	for i := n - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return true, errors.Wrap(err, "walk memory projection")
		}
		v := versions[i]
		if v.TS == 0 {
			break
		}
		row := MVCCVersion{Key: key, CommitTS: v.TS, Value: v.Value, Tombstone: v.Tombstone, ExpireAt: v.ExpireAt, adoptionEpoch: v.adoptionEpoch}
		next, stop, err := visit(v4SourceVersion{MVCCVersion: row}, s.versionRetirement)
		if err != nil || stop {
			return true, err
		}
		if next {
			break
		}
	}
	return false, nil
}
