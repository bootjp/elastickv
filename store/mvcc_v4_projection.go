package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sort"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	v4Value  = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE
	v4Delete = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE
	v4Absent = pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT
)

// v4AliasProjection is the source view of an already validated alias
// descriptor. Construction checks the supported bracket shape, not authority.
// There is deliberately no RPC or migration caller until the hold, ownership
// and fenced cut can be verified together.
type v4AliasProjection struct {
	start, end, routeStart, routeEnd []byte
	floor, cut                       uint64
	headerDigest                     [sha256.Size]byte
}

func newV4AliasProjection(h *pb.MigrationV4JobHeader) (*v4AliasProjection, error) {
	const legacyAliasBracket = 43 // distribution.MigrationFamilyLegacyListMetaDelta (wire ID)
	start := []byte(LegacyListMetaDeltaPrefix)
	end := PrefixScanEnd(start)
	if h.GetBracketId() != legacyAliasBracket || !bytes.Equal(h.PhysicalStart, start) || !bytes.Equal(h.PhysicalEnd, end) ||
		len(h.DescriptorDigest) != sha256.Size || h.HistoryFloor == 0 || h.HistoryFloor > h.FencedCut ||
		(len(h.RouteEnd) > 0 && bytes.Compare(h.RouteStart, h.RouteEnd) >= 0) {
		return nil, ErrMigrationOwnership
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h)
	if err != nil {
		return nil, errors.Wrap(err, "marshal projection header")
	}
	return &v4AliasProjection{start: start, end: end, routeStart: bytes.Clone(h.RouteStart), routeEnd: bytes.Clone(h.RouteEnd),
		floor: h.HistoryFloor, cut: h.FencedCut, headerDigest: sha256.Sum256(wire)}, nil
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
func (p *v4AliasProjection) event(row v4SourceVersion, state versionRetirementState) (*pb.MigrationV4Event, error) {
	baseOwned, deltaOwned := p.aliases(row.Key, row.CommitTS)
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

// MigrationV4PageLimits bounds one transfer page. ScanRows counts examined logical versions, including versions producing no
// event. Bytes limits the complete encoded MigrationV4Page.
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
	return p.buildPage(ctx, source, seq, prior, limits, nil)
}

func (p *v4AliasProjection) buildPage(ctx context.Context, source v4ProjectionSource, seq uint64, prior *pb.MigrationV4Cursor, limits v4ProjectionLimits, evidence *MigrationV4PageEvidence) (*pb.MigrationV4Page, error) {
	if !limits.valid() {
		return nil, ErrInvalidExportBudget
	}
	if seq == 0 || (seq == 1) != (prior == nil) {
		return nil, ErrInvalidExportCursor
	}
	start, cursor, err := p.pageStart(prior)
	if err != nil {
		return nil, err
	}
	page := &pb.MigrationV4Page{Sequence: seq, PriorCursor: proto.CloneOf(prior), HeaderDigest: bytes.Clone(p.headerDigest[:]), EventDigest: make([]byte, sha256.Size), OrderedEvents: &pb.MigrationV4Events{}}
	// The empty envelope already includes the events field and a one-byte
	// length. Add the nested event bytes and the change in that length prefix.
	builder := v4PageBuilder{projection: p, page: page, limits: limits, envelope: proto.Size(page), evidence: evidence}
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
	return s.walkHistoryVersionsWith(ctx, s.raftEntryReader(ctx), start, p.end, cursor, nil, func(row MVCCVersion) (bool, bool, error) { return visit(v4SourceVersion{MVCCVersion: row}, state) })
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
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return false, err
	}
	return s.walkV4Keys(ctx, start, p.end, pos, visit)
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
		versions, ok := value.([]VersionedValue)
		if !ok || len(versions) == 0 || versions[len(versions)-1].TS == 0 {
			return false, errors.Wrap(errV4Stream, "invalid memory projection versions")
		}
		stop, err := s.visitV4Versions(ctx, key, versions, pos, visit)
		if stop || err != nil {
			return false, err
		}
	}
	return true, errors.Wrap(ctx.Err(), "walk memory projection")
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
		if len(prior.ProtoReflect().GetUnknown()) != 0 || len(prior.RawKey) == 0 || prior.OriginalTs == 0 {
			return nil, nil, ErrInvalidExportCursor
		}
		cursor = pebbleMemComparableKeys.encodeExportCursor(prior.RawKey, prior.OriginalTs, exportCursorTagEmitted)
		if err := ValidateMVCCHistoryCursorForRange(cursor, start, p.end); err != nil {
			return nil, nil, err
		}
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
	evidence                                 *MigrationV4PageEvidence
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

func (b *v4PageBuilder) visit(row v4SourceVersion, state versionRetirementState) (bool, bool, error) {
	event, err := b.projection.event(row, state)
	if err != nil {
		return false, false, err
	}
	next := &pb.MigrationV4Cursor{RawKey: row.Key, OriginalTs: row.CommitTS}
	added := 0
	if event != nil {
		added = proto.Size(&pb.MigrationV4Events{Events: []*pb.MigrationV4Event{event}})
	}
	next.RawKey = bytes.Clone(next.RawKey)
	if !b.fits(added, next) {
		if b.scanned == 0 {
			return false, false, ErrInvalidExportBudget
		}
		return false, true, nil
	}
	if event != nil {
		event.RawKey = bytes.Clone(event.RawKey)
		event.Payload = bytes.Clone(event.Payload)
		b.page.OrderedEvents.Events = append(b.page.OrderedEvents.Events, event)
	} else if b.evidence != nil {
		b.evidence.Skipped = append(b.evidence.Skipped, next)
	}
	b.scanned++
	b.keyBytes += len(row.Key)
	b.eventsBytes += added
	b.page.NextCursor = next
	return row.CommitTS <= b.projection.floor, b.scanned == b.limits.ScanRows || len(b.page.OrderedEvents.Events) == b.limits.Rows, nil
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
