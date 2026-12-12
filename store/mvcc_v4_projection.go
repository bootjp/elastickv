package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sort"

	"github.com/bootjp/elastickv/internal/s3keys"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	v4Value  = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE
	v4Delete = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE
	v4Absent = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT
)

// MigrationV4BracketProjection binds a participant's locally derived catalog
// selector to its exact header. The alias uses value-dependent routing in the
// store. All other export brackets require SelectKey on both participants.
type MigrationV4BracketProjection struct {
	Header    *pb.MigrationV4JobHeader
	SelectKey func([]byte) (bool, error)
}

const v4LegacyAliasBracket = 43 // distribution.MigrationFamilyLegacyListMetaDelta

// v4AliasProjection also carries the planner selector for ordinary brackets.
type v4AliasProjection struct {
	start, end, routeStart, routeEnd []byte
	floor, cut                       uint64
	headerDigest                     [sha256.Size]byte
	selectKey                        func([]byte) (bool, error)
}

func newV4AliasProjection(h *pb.MigrationV4JobHeader) (*v4AliasProjection, error) {
	return newV4Projection(h, nil)
}

func newV4Projection(h *pb.MigrationV4JobHeader, local *MigrationV4BracketProjection) (*v4AliasProjection, error) {
	if !validV4ProjectionScope(h) {
		return nil, ErrMigrationOwnership
	}
	if local != nil && !proto.Equal(local.Header, h) {
		return nil, ErrMigrationOwnership
	}
	selectKey, err := local.selector(h)
	if err != nil {
		return nil, err
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h)
	if err != nil {
		return nil, errors.Wrap(err, "marshal projection header")
	}
	return &v4AliasProjection{start: bytes.Clone(h.PhysicalStart), end: bytes.Clone(h.PhysicalEnd), selectKey: selectKey,
		routeStart: bytes.Clone(h.RouteStart), routeEnd: bytes.Clone(h.RouteEnd),
		floor: h.HistoryFloor, cut: h.FencedCut, headerDigest: sha256.Sum256(wire)}, nil
}

func validV4ProjectionScope(h *pb.MigrationV4JobHeader) bool {
	return h != nil && len(h.DescriptorDigest) == sha256.Size && h.HistoryFloor > 0 && h.HistoryFloor <= h.FencedCut &&
		(len(h.RouteEnd) == 0 || bytes.Compare(h.RouteStart, h.RouteEnd) < 0)
}

func (local *MigrationV4BracketProjection) selector(h *pb.MigrationV4JobHeader) (func([]byte) (bool, error), error) {
	if h.BracketId == v4LegacyAliasBracket {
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
	// Pebble tombstone payloads are private to the physical history reader.
	// Consult it only after admitting this position to the local scan budget.
	checkMarker func(MVCCVersion) (bool, error)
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
func (p *v4AliasProjection) event(row v4SourceVersion, state versionRetirementState) (*pb.MigrationV4Event, error) {
	baseOwned, deltaOwned, err := p.selectedRoutes(row.Key, row.CommitTS)
	if err != nil {
		return nil, err
	}
	if !baseOwned && !deltaOwned {
		return nil, nil
	}
	e := &pb.MigrationV4Event{RawKey: row.Key, OriginalTs: row.CommitTS, Kind: v4Absent}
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
	if p.selectKey == nil {
		base, delta = p.aliases(key, ts)
		return base, delta, nil
	}
	owned, err := p.selectKey(key)
	// Ordinary rows have the same owner for every payload.
	return owned, owned, err
}

func (p *v4AliasProjection) acceptsEvent(e *pb.MigrationV4Event) bool {
	base, delta, err := p.selectedRoutes(e.RawKey, e.OriginalTs)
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
	return bytes.Compare(key, p.start) >= 0 && !pastScanEnd(key, p.end) && !bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix))
}

// The canonical decoder has already checked ordering, event payloads, and
// cursor presence. Both new pages and durable pages must agree with this
// participant's physical interval, route ownership and retained anchor.
func (p *v4AliasProjection) validateProjectedPage(page *pb.MigrationV4Page) error {
	if !bytes.Equal(page.HeaderDigest, p.headerDigest[:]) {
		return errV4Stream
	}
	if !p.containsCursor(page.PriorCursor) || !p.containsCursor(page.NextCursor) {
		return errV4Stream
	}
	return p.validateProjectedEvents(page)
}

func (p *v4AliasProjection) containsCursor(c *pb.MigrationV4Cursor) bool {
	if c == nil {
		return true
	}
	base, delta, err := p.selectedRoutes(c.RawKey, c.OriginalTs)
	return err == nil && (base || delta)
}

func (p *v4AliasProjection) validateProjectedEvents(page *pb.MigrationV4Page) error {
	key, ts := page.PriorCursor.GetRawKey(), page.PriorCursor.GetOriginalTs()
	for _, e := range page.OrderedEvents.Events {
		if !p.acceptsEvent(e) || bytes.Equal(e.RawKey, key) && ts <= p.floor {
			return errV4Stream
		}
		key, ts = e.RawKey, e.OriginalTs
	}
	if c := page.NextCursor; c != nil && (len(page.OrderedEvents.Events) == 0 || !bytes.Equal(c.RawKey, key) || c.OriginalTs != ts) {
		return errV4Stream
	}
	return nil
}

func setV4Value(e *pb.MigrationV4Event, row v4SourceVersion, baseOwned, deltaOwned bool) {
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
// the local scan, including discarded positions. Only emitted events can divide
// the authenticated stream into pages. Bytes limits the complete encoded page.
type MigrationV4PageLimits struct{ ScanRows, Rows, KeyBytes, Bytes int }

type v4ProjectionLimits = MigrationV4PageLimits

func (l MigrationV4PageLimits) valid() bool {
	return l.ScanRows > 0 && l.Rows > 0 && l.KeyBytes > 0 && l.Bytes > 0
}

type v4ProjectionVisit func(v4SourceVersion, versionRetirementState) (nextKey, stop bool, err error)
type v4ProjectionSource interface {
	walkV4Projection(context.Context, *v4AliasProjection, []byte, []byte, v4ProjectionVisit) (bool, error)
}

func (p *v4AliasProjection) page(ctx context.Context, source v4ProjectionSource, seq uint64, prior *pb.MigrationV4Cursor, limits v4ProjectionLimits) (*pb.MigrationV4Page, error) {
	if !limits.valid() {
		return nil, ErrInvalidExportBudget
	}
	if seq == 0 || (seq == 1) != (prior == nil) {
		return nil, ErrInvalidExportCursor
	}
	if len(prior.GetRawKey()) > limits.KeyBytes {
		return nil, ErrInvalidExportBudget
	}
	start, cursor, err := p.pageStart(prior)
	if err != nil {
		return nil, err
	}
	page := &pb.MigrationV4Page{Sequence: seq, PriorCursor: proto.CloneOf(prior), HeaderDigest: bytes.Clone(p.headerDigest[:]), EventDigest: make([]byte, sha256.Size), OrderedEvents: &pb.MigrationV4Events{}}
	// The empty envelope already includes the events field and a one-byte
	// length. Add the nested event bytes and the change in that length prefix.
	builder := v4PageBuilder{projection: p, page: page, limits: limits, envelope: proto.Size(page)}
	done, err := source.walkV4Projection(ctx, p, start, cursor, builder.visit)
	if err != nil {
		return nil, err
	}
	if done {
		page.NextCursor = nil
		page.Terminal = true
	}
	if proto.Size(page) > limits.Bytes {
		return nil, ErrInvalidExportBudget
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(page.OrderedEvents)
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
	checkMarker := func(row MVCCVersion) (bool, error) {
		return s.v4RetiredMarker(reader, row, p.floor)
	}
	return walkV4ReplicatedRanges(start, p.end, cursor, func(lo, hi, resume []byte) (bool, error) {
		return s.walkHistoryVersionsWith(ctx, reader, lo, hi, resume, nil, func(row MVCCVersion) (bool, bool, error) {
			return visit(v4SourceVersion{MVCCVersion: row, checkMarker: checkMarker}, state)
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

// Local chunk blobs cannot supply scan evidence. Seek over the whole
// namespace so their presence and size never affect replicated pagination.
func walkV4ReplicatedRanges(start, end, cursor []byte, walk func([]byte, []byte, []byte) (bool, error)) (bool, error) {
	prefix := []byte(s3keys.ChunkBlobPrefix)
	after := PrefixScanEnd(prefix)
	if pastScanEnd(prefix, end) || bytes.Compare(start, after) >= 0 {
		return walk(start, end, cursor)
	}
	if bytes.Compare(start, prefix) < 0 {
		if done, err := walk(start, prefix, cursor); err != nil || !done {
			return done, err
		}
	}
	if pastScanEnd(after, end) {
		return true, nil
	}
	return walk(after, end, nil)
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

func (p *v4AliasProjection) pageStart(prior *pb.MigrationV4Cursor) ([]byte, []byte, error) {
	start := p.start
	var cursor []byte
	if prior != nil {
		if len(prior.ProtoReflect().GetUnknown()) != 0 || len(prior.RawKey) == 0 || prior.OriginalTs == 0 || !p.containsCursor(prior) {
			return nil, nil, ErrInvalidExportCursor
		}
		cursor = pebbleMemComparableKeys.encodeExportCursor(prior.RawKey, prior.OriginalTs, exportCursorTagEmitted)
		if err := ValidateMVCCHistoryCursorForRange(cursor, start, p.end); err != nil {
			return nil, nil, err
		}
		start = prior.RawKey
		if prior.OriginalTs <= p.floor {
			// The anchor finished this key, regardless of surplus predecessors.
			start = append(bytes.Clone(prior.RawKey), 0)
			cursor = nil
		}
	}
	return start, cursor, nil
}

type v4PageBuilder struct {
	projection                               *v4AliasProjection
	page                                     *pb.MigrationV4Page
	limits                                   v4ProjectionLimits
	scannedKeyBytes                          int
	envelope, scanned, keyBytes, eventsBytes int
}

func (b *v4PageBuilder) fits(added int, next *pb.MigrationV4Cursor) bool {
	if added < 0 || added > b.limits.Bytes-b.eventsBytes || len(next.RawKey) > b.limits.KeyBytes-b.keyBytes {
		return false
	}
	size := b.eventsBytes + added
	if size < 0 {
		return false
	}
	remaining := b.limits.Bytes - size
	prefixGrowth := protowire.SizeVarint(uint64(size)) - 1
	if b.envelope > remaining || prefixGrowth > remaining-b.envelope {
		return false
	}
	return proto.Size(&pb.MigrationV4Page{NextCursor: next}) <= remaining-b.envelope-prefixGrowth
}

func (b *v4PageBuilder) advances(row v4SourceVersion) bool {
	prev := b.page.NextCursor
	if prev == nil {
		prev = b.page.PriorCursor
	}
	return row.CommitTS != 0 && v4PositionBefore(prev.GetRawKey(), prev.GetOriginalTs(), row.Key, row.CommitTS) &&
		(!bytes.Equal(prev.GetRawKey(), row.Key) || prev.GetOriginalTs() > b.projection.floor)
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
	if row.checkMarker != nil {
		retired, err := row.checkMarker(row.MVCCVersion)
		if retired || err != nil {
			return retired, false, err
		}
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

func (b *v4PageBuilder) emit(event *pb.MigrationV4Event) (bool, bool, error) {
	next := &pb.MigrationV4Cursor{RawKey: event.RawKey, OriginalTs: event.OriginalTs}
	added := proto.Size(&pb.MigrationV4Events{Events: []*pb.MigrationV4Event{event}})
	if !b.fits(added, next) {
		if b.page.NextCursor == nil {
			return false, false, ErrInvalidExportBudget
		}
		return false, true, nil
	}
	event.RawKey = bytes.Clone(event.RawKey)
	next.RawKey = event.RawKey
	event.Payload = bytes.Clone(event.Payload)
	b.page.OrderedEvents.Events = append(b.page.OrderedEvents.Events, event)
	b.keyBytes += len(event.RawKey)
	b.eventsBytes += added
	b.page.NextCursor = next
	return event.OriginalTs <= b.projection.floor, len(b.page.OrderedEvents.Events) == min(b.limits.Rows, b.limits.ScanRows), nil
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
