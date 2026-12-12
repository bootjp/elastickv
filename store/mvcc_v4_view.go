package store

import (
	"bytes"
	"context"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// A private view can only be used during its owning indexed transaction.
// Production publication additionally requires the catalog generation, exact
// promotion of every bracket, adopted epochs and a retained read fence.
type v4PrivateView struct {
	*v4Staging
	ctx   context.Context
	st    RaftControlMetadataStore
	pages uint64
}

func v4IndexedScope(ctx context.Context, st RaftControlMetadataStore) any {
	switch owner := st.(type) {
	case *mvccStore:
		sc := owner.memoryEntryScope(ctx)
		if sc.activeV4Scope() {
			return sc
		}
	case *pebbleStore:
		sc := owner.raftEntryScopeFrom(ctx)
		if sc.activeV4Scope() {
			return sc
		}
	}
	return nil
}

func (s *v4Staging) openPrivateView(ctx context.Context, st RaftControlMetadataStore) (*v4PrivateView, error) {
	seal, err := s.readPrivateSeal(ctx, st)
	if err != nil {
		return nil, err
	}
	count, err := s.verifySeal(ctx, st, seal)
	if err != nil {
		return nil, err
	}
	return &v4PrivateView{s, ctx, st, count}, nil
}

// The selected source header was matched to the durable header before this
// call. The seal was installed only after full chain verification, and sealed
// pages cannot be replaced or extended. Check the durable marker and progress
// here and validate individual pages on demand so opening a page export can
// seek directly into the sealed stream.
func (s *v4Staging) openSealedSource(ctx context.Context, st RaftControlMetadataStore) (*v4PrivateView, error) {
	seal, err := s.readPrivateSeal(ctx, st)
	if err != nil {
		return nil, err
	}
	last, count, err := s.progress(ctx, st)
	if err != nil {
		return nil, err
	}
	if last != seal.TerminalSequence || !bytes.Equal(seal.HeaderDigest, s.headerDigest[:]) ||
		!bytes.Equal(seal.RangeEnd, s.end) || count > seal.EventCount || (count == 0) != (seal.EventCount == 0) {
		return nil, errV4Stream
	}
	if _, err := s.readProfile(ctx, st); err != nil {
		return nil, err
	}
	return &v4PrivateView{s, ctx, st, count}, nil
}

func (s *v4Staging) readPrivateSeal(ctx context.Context, st RaftControlMetadataStore) (*v4.Seal, error) {
	if v4IndexedScope(ctx, st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	b, err := readV4Metadata(ctx, st, s.key('s', 0))
	if err != nil {
		return nil, err
	}
	var seal v4.Seal
	if err = s.codec.DecodeSeal(b, &seal); err != nil {
		return nil, errors.Wrap(err, "decode private view seal")
	}
	return &seal, nil
}

func (v *v4PrivateView) eventPage(slot uint64) (*v4.Page, error) {
	if v4IndexedScope(v.ctx, v.st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	seq, err := v.directoryPage(v.ctx, v.st, slot)
	if err != nil {
		return nil, err
	}
	p, err := v.readPage(v.ctx, v.st, seq)
	if err != nil {
		return nil, err
	}
	if len(p.OrderedEvents.Events) == 0 {
		return nil, errV4Stream
	}
	return p, nil
}

// The durable two-level index is ordered by header scope, then page fence,
// then (raw key ascending, original TS descending) within the page.
func (v *v4PrivateView) seek(key []byte, ts uint64) (uint64, error) {
	lo, hi := uint64(1), v.pages
	for lo < hi {
		mid := lo + ((hi - lo) >> 1)
		p, err := v.eventPage(mid)
		if err != nil {
			return 0, err
		}
		events := p.OrderedEvents.Events
		c := events[len(events)-1]
		cmp := bytes.Compare(c.RawKey, key)
		if cmp < 0 || cmp == 0 && c.OriginalTS > ts {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (v *v4PrivateView) point(route, key []byte, ts uint64) (*v4.Event, error) {
	if v4IndexedScope(v.ctx, v.st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	if ts < v.floor || ts > v.cut {
		return nil, ErrMigrationOwnership
	}
	if !v.owns(route) || !v4RouteMatches(route, key) {
		return nil, ErrMigrationOwnership
	}
	if v.pages == 0 {
		return nil, ErrKeyNotFound
	}
	return v.findPoint(route, key, ts)
}

func (v *v4PrivateView) findPoint(route, key []byte, ts uint64) (*v4.Event, error) {
	seq, err := v.seek(key, ts)
	if err != nil {
		return nil, err
	}
	for {
		p, err := v.eventPage(seq)
		if err != nil {
			return nil, err
		}
		for _, e := range p.OrderedEvents.Events {
			cmp := bytes.Compare(e.RawKey, key)
			if cmp > 0 {
				return nil, ErrKeyNotFound
			}
			if cmp == 0 && e.OriginalTS <= ts {
				return v4RouteEvent(route, e)
			}
		}
		if seq == v.pages || bytes.Compare(p.NextCursor.Key(), key) > 0 {
			return nil, ErrKeyNotFound
		}
		seq++
	}
}

func v4RouteMatches(route, key []byte) bool {
	delta := ExtractLegacyListUserKeyFromDelta(key)
	return route != nil && delta != nil && (bytes.Equal(route, delta) || bytes.Equal(route, ExtractListUserKey(key)))
}

func v4RouteEvent(route []byte, e *v4.Event) (*v4.Event, error) {
	if e.Kind == v4Absent {
		return nil, ErrKeyNotFound
	}
	if e.Kind == v4Value && !bytes.Equal(route, v4ValueRoute(e)) {
		return nil, ErrKeyNotFound
	}
	return e, nil
}

func (v *v4PrivateView) record(route, key []byte, ts uint64) (VersionedValue, error) {
	e, err := v.point(route, key, ts)
	if err != nil {
		return VersionedValue{}, err
	}
	return VersionedValue{TS: e.OriginalTS, Value: e.Payload, ExpireAt: e.ExpireAt, Tombstone: e.Kind == v4Delete}, nil
}

// Scan visits one logical route. Reverse page traversal sees older versions
// first, so keep replacing the candidate until the key is complete.
func (v *v4PrivateView) scan(route, start, end []byte, ts uint64, reverse, keysOnly bool, emit func([]byte, VersionedValue) error) error {
	if v4IndexedScope(v.ctx, v.st) == nil {
		return ErrRaftControlScopeRequired
	}
	if !v.owns(route) || ts < v.floor || ts > v.cut {
		return ErrMigrationOwnership
	}
	if v.pages == 0 {
		return nil
	}
	first, err := v.seek(start, ^uint64(0))
	if err != nil {
		return err
	}
	last := v.pages
	if len(end) > 0 {
		if bytes.Compare(start, end) >= 0 {
			return nil
		}
		last, err = v.seek(end, ^uint64(0))
		if err != nil {
			return err
		}
	}
	scan := v4RouteScan{route: route, start: start, end: end, ts: ts, reverse: reverse, keysOnly: keysOnly, emit: emit}
	return v.scanPages(first, last, &scan)
}

func (v *v4PrivateView) scanPages(first, last uint64, scan *v4RouteScan) error {
	seq := first
	if scan.reverse {
		seq = last
	}

	for {
		p, err := v.eventPage(seq)
		if err != nil {
			return err
		}
		if err := scan.visitPage(p.OrderedEvents.Events); err != nil {
			return err
		}
		if scan.reverse {
			if seq == first {
				break
			}
			seq--
		} else {
			if seq == last {
				break
			}
			seq++
		}
	}
	return scan.flush()
}

func (v *v4PrivateView) walkV4Projection(ctx context.Context, p *v4AliasProjection, start, cursor []byte, visit v4ProjectionVisit) (bool, error) {
	if v4IndexedScope(v.ctx, v.st) == nil {
		return false, ErrRaftControlScopeRequired
	}
	if !v.coversProjection(p) {
		return false, ErrMigrationOwnership
	}
	if v.pages == 0 {
		return true, nil
	}
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return false, err
	}
	key, ts := start, ^uint64(0)
	if pos.hasKey {
		key, ts = pos.key, pos.commitTS
	}
	seq, err := v.seek(key, ts)
	if err != nil {
		return false, err
	}
	return v.visitProjectionPages(ctx, seq, key, ts, pos.hasKey, visit)
}

func (v *v4PrivateView) visitProjectionPages(ctx context.Context, seq uint64, key []byte, ts uint64, hasCursor bool, visit v4ProjectionVisit) (bool, error) {
	var skip []byte
	for {
		if err := ctx.Err(); err != nil {
			return false, errors.Wrap(err, "visit projection pages")
		}
		page, err := v.eventPage(seq)
		if err != nil {
			return false, err
		}
		stop, err := visitV4ViewPage(page, key, ts, hasCursor, &skip, visit)
		if stop || err != nil {
			return false, err
		}
		if seq == v.pages {
			return true, nil
		}
		seq++
		if skip != nil && bytes.Equal(page.OrderedEvents.Events[len(page.OrderedEvents.Events)-1].RawKey, skip) {
			after, err := v.seek(append(bytes.Clone(skip), 0), ^uint64(0))
			if err != nil {
				return false, err
			}
			seq = max(seq, after)
		}
	}
}

func (v *v4PrivateView) get(route, key []byte, ts uint64) (VersionedValue, error) {
	row, err := v.record(route, key, ts)
	if err != nil {
		return VersionedValue{}, err
	}
	if _, ok := row.valueAt(ts); !ok {
		return VersionedValue{}, ErrKeyNotFound
	}
	return row, nil
}

// An exact committed-version probe counts an expired value or tombstone at
// its original timestamp. A route-scoped absence has no committed identity.
func (v *v4PrivateView) committedAt(route, key []byte, ts uint64) (bool, error) {
	row, err := v.record(route, key, ts)
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	return row.TS == ts && err == nil, err
}

// latestRecord is the CAS metadata at the fenced cut. A published generation
// must additionally account for all locally adopted and post-cut writes.
func (v *v4PrivateView) latestRecord(route, key []byte) (VersionedValue, error) {
	row, err := v.record(route, key, v.cut)
	row.Value = nil
	return row, err
}

func (sc *memoryRaftEntry) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.index != 0 && !sc.controlOnly
}

func (sc *raftEntryScope) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.appliedIndex != 0 && !sc.controlOnly
}

func v4ValueRoute(e *v4.Event) []byte {
	if IsListMetaDeltaValue(e.Payload) {
		return ExtractLegacyListUserKeyFromDelta(e.RawKey)
	}
	return ExtractListUserKey(e.RawKey)
}

type v4RouteScan struct {
	route, start, end []byte
	ts                uint64
	reverse, keysOnly bool
	emit              func([]byte, VersionedValue) error
	candidate         *v4.Event
	candidateValue    v4.Event
	candidateMatches  bool
}

func (s *v4RouteScan) ownCandidate() {
	if s.candidate == nil || s.candidate == &s.candidateValue {
		return
	}
	s.candidateValue = *s.candidate
	s.candidateValue.RawKey = bytes.Clone(s.candidate.RawKey)
	if s.keysOnly {
		s.candidateValue.Payload = nil
	} else {
		s.candidateValue.Payload = bytes.Clone(s.candidate.Payload)
	}
	s.candidate = &s.candidateValue
}

func (s *v4RouteScan) selectCandidate(e *v4.Event) {
	s.candidate = e
	s.candidateMatches = s.keysOnly && e.Kind == v4Value && bytes.Equal(s.route, v4ValueRoute(e))
}

func (s *v4RouteScan) matchesCandidate(e *v4.Event, cached bool) bool {
	if s.keysOnly {
		return cached
	}
	return bytes.Equal(s.route, v4ValueRoute(e))
}

func (s *v4RouteScan) flush() error {
	if s.candidate == nil {
		return nil
	}
	e := s.candidate
	matches := s.candidateMatches
	s.candidate = nil
	s.candidateMatches = false
	if e.Kind != v4Value || e.ExpireAt != 0 && e.ExpireAt <= s.ts {
		return nil
	}
	// A newer value on the other alias masks older values for this route.
	if !s.matchesCandidate(e, matches) {
		return nil
	}
	row := VersionedValue{TS: e.OriginalTS, ExpireAt: e.ExpireAt}
	if !s.keysOnly {
		row.Value = e.Payload
	}
	key := e.RawKey
	if e != &s.candidateValue {
		key = bytes.Clone(key)
		row.Value = bytes.Clone(row.Value)
	}
	return s.emit(key, row)
}

func (s *v4RouteScan) visitPage(events []*v4.Event) error {
	for i := range events {
		n := i
		if s.reverse {
			n = len(events) - 1 - i
		}
		e := events[n]
		if !s.includes(e) {
			continue
		}
		if s.candidate != nil && !bytes.Equal(s.candidate.RawKey, e.RawKey) {
			if err := s.flush(); err != nil {
				return err
			}
		}
		if s.candidate == nil || s.reverse {
			s.selectCandidate(e)
		}
	}
	s.ownCandidate()
	return nil
}

func visitV4ViewPage(page *v4.Page, key []byte, ts uint64, hasCursor bool, skip *[]byte, visit v4ProjectionVisit) (bool, error) {
	for _, e := range page.OrderedEvents.Events {
		cmp := bytes.Compare(e.RawKey, key)
		if cmp < 0 || cmp == 0 && hasCursor && e.OriginalTS >= ts || bytes.Equal(*skip, e.RawKey) {
			continue
		}
		row := v4SourceVersion{MVCCVersion: MVCCVersion{Key: e.RawKey, Value: e.Payload, CommitTS: e.OriginalTS, Tombstone: e.Kind == v4Delete, ExpireAt: e.ExpireAt}, scopedAbsent: e.Kind == v4Absent}
		next, stop, err := visit(row, versionRetirementState{})
		if err != nil || stop {
			return true, err
		}
		if next {
			*skip = e.RawKey
		}
	}
	return false, nil
}

func (v *v4PrivateView) coversProjection(p *v4AliasProjection) bool {
	if p.floor < v.floor || p.cut > v.cut || bytes.Compare(p.routeStart, v.routeStart) < 0 {
		return false
	}
	return len(v.routeEnd) == 0 || len(p.routeEnd) > 0 && bytes.Compare(p.routeEnd, v.routeEnd) <= 0
}

func (s *v4RouteScan) includes(e *v4.Event) bool {
	return e.OriginalTS <= s.ts && bytes.Compare(e.RawKey, s.start) >= 0 && !pastScanEnd(e.RawKey, s.end) && v4RouteMatches(s.route, e.RawKey)
}
