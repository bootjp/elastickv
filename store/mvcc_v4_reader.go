package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// GenerationReader resolves a single bracket inside the indexed entry.
// A seal alone is insufficient: only the applied owner supplies the
// target's pre-cut watermark. No read may outlive this entry.
type GenerationReader struct {
	generation *MigrationGeneration
	floor      uint64
	routeID    uint64
	checkRow   bool
}

func (g *MigrationGeneration) Reader() (GenerationReader, error) {
	owner, err := g.readerOwner()
	if err != nil {
		return GenerationReader{}, err
	}
	if err := g.VerifyRows(); err != nil {
		return GenerationReader{}, err
	}
	return g.readerForOwner(owner)
}

func (g *MigrationGeneration) readerForOwner(owner MigrationOwnershipState) (GenerationReader, error) {
	floor := owner.MinWriteTSExclusive
	if floor < g.transfer.job.cut || floor == math.MaxUint64 {
		return GenerationReader{}, ErrMigrationOwnership
	}
	pinned := *g
	return GenerationReader{generation: &pinned, floor: floor, routeID: owner.RouteID}, nil
}

func (r GenerationReader) scope(ts uint64) (*raftEntryScope, error) {
	if r.generation == nil {
		return nil, ErrMigrationOwnership
	}
	t := r.generation.transfer
	if err := t.ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	sc, ok := v4IndexedScope(t.ctx, t.st).(*raftEntryScope)
	if !ok {
		return nil, ErrRaftControlScopeRequired
	}
	if ts < t.job.floor || readTSCompacted(ts, sc.store.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}
	return sc, nil
}

// HeadAt keeps tombstones and expired versions for conflict detection.
// A projected Absent is not a deletion by the new owner.
func (r GenerationReader) HeadAt(key []byte, ts uint64) (VersionedValue, error) {
	sc, err := r.scope(ts)
	if err != nil {
		return VersionedValue{}, err
	}
	return r.headAt(sc, key, ts, nil)
}

func (r GenerationReader) headAt(sc *raftEntryScope, key []byte, ts uint64, expected *v4.Event) (VersionedValue, error) {
	g := r.generation
	if err := sc.store.checkMVCCReclamationKey(g.transfer.ctx, key); err != nil {
		return VersionedValue{}, err
	}
	base, delta, err := g.transfer.job.selectedRoutes(key, min(ts, g.transfer.job.cut))
	if err != nil {
		return VersionedValue{}, err
	}
	if !base && !delta {
		return VersionedValue{}, ErrMigrationOwnership
	}
	if ts > r.floor {
		head, err := r.liveHeadAbove(sc, key, ts, r.floor)
		if err != nil || head.TS != 0 {
			return head, err
		}
	}
	return r.readBaseHead(sc, key, ts, expected)
}

var errProjectedGenerationAbsence = errors.New("store: projected absence marker")

func (r GenerationReader) readBaseHead(sc *raftEntryScope, key []byte, ts uint64, expected *v4.Event) (VersionedValue, error) {
	g := r.generation
	record, err := g.baseHead(sc, key, ts)
	if r.checkRow {
		err = g.checkBaseHead(key, ts, record, err, expected)
		if err != nil && !errors.IsAny(err, ErrKeyNotFound, errProjectedGenerationAbsence, ErrReadBudgetExceeded) {
			sc.store.generationVerification.invalidate()
		}
	}
	if errors.Is(err, errProjectedGenerationAbsence) {
		return VersionedValue{}, ErrKeyNotFound
	}
	return record, err
}

// Reconcile a cache hit with the indexed export as well as the copied row.
// A projected absence still requires its copied marker.
func (g *MigrationGeneration) checkBaseHead(key []byte, ts uint64, row VersionedValue, rowErr error, expected *v4.Event) error {
	if rowErr != nil && !errors.IsAny(rowErr, ErrKeyNotFound, errProjectedGenerationAbsence) {
		return rowErr
	}
	if expected == nil {
		var err error
		expected, err = g.seek(key, min(ts, g.transfer.job.cut))
		if err != nil {
			return err
		}
	}
	if !matchesGenerationEvent(row, rowErr, expected) {
		return errV4Stream
	}
	return rowErr
}

func matchesGenerationEvent(row VersionedValue, rowErr error, e *v4.Event) bool {
	if e == nil {
		return errors.Is(rowErr, ErrKeyNotFound)
	}
	if e.Kind == v4.Absent {
		return errors.Is(rowErr, errProjectedGenerationAbsence) && row.TS == e.OriginalTS && row.ExpireAt == e.ExpireAt
	}
	return rowErr == nil && row.TS == e.OriginalTS && row.ExpireAt == e.ExpireAt &&
		row.Tombstone == (e.Kind == v4.Delete) && bytes.Equal(row.Value, e.Payload)
}

// Reader verified the complete immutable row set in this entry. The
// descending timestamp suffix allows one seek even for overflow keys.
func (g *MigrationGeneration) baseHead(sc *raftEntryScope, key []byte, ts uint64) (VersionedValue, error) {
	raw, overflow := g.transfer.rowKey(key, min(ts, g.transfer.job.cut))
	lower := sc.store.keys.meta(append([]byte(RaftControlMetadataPrefix), raw...))
	prefix := lower[:len(lower)-timestampSize]
	it, err := sc.generationData().NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: PrefixScanEnd(bytes.Clone(prefix))})
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	defer it.Close()
	if !it.First() {
		if err := it.Error(); err != nil {
			return VersionedValue{}, errors.WithStack(err)
		}
		return VersionedValue{}, ErrKeyNotFound
	}
	if len(it.Key()) != len(lower) || !bytes.HasPrefix(it.Key(), prefix) {
		return VersionedValue{}, errV4Stream
	}
	stamp := ^binary.BigEndian.Uint64(it.Key()[len(prefix):])
	plain, err := sc.store.controlValueAt(it, ReadBudgetFromContext(g.transfer.ctx))
	if err != nil {
		return VersionedValue{}, err
	}
	return decodeGenerationRow(plain, key, overflow, stamp)
}

func decodeGenerationRow(plain, key []byte, overflow bool, stamp uint64) (VersionedValue, error) {
	const header = 1 + timestampSize
	if len(plain) < header || stamp == 0 {
		return VersionedValue{}, errV4Stream
	}
	kind := v4.EventKind(plain[0])
	record := VersionedValue{TS: stamp, ExpireAt: binary.BigEndian.Uint64(plain[1:header])}
	body := plain[header:]
	if overflow {
		size, n := binary.Uvarint(body)
		if !validOverflowKey(body, key, n, size) {
			return VersionedValue{}, errV4Stream
		}
		body = body[n+len(key):]
	}
	switch kind {
	case v4.Value:
		record.Value = body
	case v4.Delete:
		record.Tombstone = true
	case v4.Absent:
		return record, errProjectedGenerationAbsence
	default:
		return VersionedValue{}, errV4Stream
	}
	return record, nil
}

func validOverflowKey(body, key []byte, n int, size uint64) bool {
	return n > 0 && size == uint64(len(key)) && bytes.HasPrefix(body[n:], key)
}

func (r GenerationReader) liveHeadAbove(sc *raftEntryScope, key []byte, ts, floor uint64) (VersionedValue, error) {
	s := sc.store
	seek, end := s.keys.pointBounds(key, ts)
	it, err := sc.generationData().NewIter(&pebble.IterOptions{LowerBound: seek, UpperBound: end})
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	defer it.Close()
	// Legacy layout can interleave longer keys before the exact head.
	if !s.seekLogicalVersionFrom(it, key, seek) {
		return VersionedValue{}, errors.WithStack(it.Error())
	}
	stamp, exact := s.keys.exactVersion(it.Key(), key)
	if !exact || stamp <= floor {
		return VersionedValue{}, nil
	}
	return r.decodeLive(s, it, stamp, key)
}

func (r GenerationReader) decodeLive(s *pebbleStore, it *pebble.Iterator, stamp uint64, key []byte) (VersionedValue, error) {
	budget := ReadBudgetFromContext(r.generation.transfer.ctx)
	if err := budget.reserveStoredValue(it); err != nil {
		return VersionedValue{}, err
	}
	raw, err := it.ValueAndErr()
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	sv, err := decodeValueView(raw)
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	plain, flag, err := s.decryptAuthenticatedForKey(it.Key(), sv, sv.Value)
	if err != nil {
		return VersionedValue{}, err
	}
	record := VersionedValue{TS: stamp, ExpireAt: sv.ExpireAt, Tombstone: sv.Tombstone}
	if sv.Tombstone {
		return record, nil
	}
	payload, err := finishValueWithinBudget(plain, flag, budget)
	if err != nil {
		return VersionedValue{}, err
	}
	job := r.generation.transfer.job
	if !job.acceptsEvent(&v4.Event{RawKey: key, OriginalTS: job.cut, Kind: v4.Value, Payload: payload}) {
		return VersionedValue{}, ErrKeyNotFound
	}
	record.Value = bytes.Clone(payload)
	return record, nil
}

func (r GenerationReader) GetAt(key []byte, ts uint64) (VersionedValue, error) {
	head, err := r.HeadAt(key, ts)
	return visibleGenerationValue(head, ts, err)
}

func (r GenerationReader) getAtWithLegacyFallback(key []byte, ts uint64, legacyErr error) (VersionedValue, error) {
	head, err := r.HeadAt(key, ts)
	if errors.Is(err, ErrKeyNotFound) {
		if legacyErr != nil {
			return VersionedValue{}, legacyErr
		}
		sc, err := r.scope(ts)
		if err != nil {
			return VersionedValue{}, err
		}
		head, err = r.liveHeadAbove(sc, key, ts, 0)
		return visibleGenerationValue(head, ts, err)
	}
	return visibleGenerationValue(head, ts, err)
}

func visibleGenerationValue(head VersionedValue, ts uint64, err error) (VersionedValue, error) {
	if err != nil {
		return VersionedValue{}, err
	}
	if head.TS == 0 || head.Tombstone || (head.ExpireAt != 0 && head.ExpireAt <= ts) {
		return VersionedValue{}, ErrKeyNotFound
	}
	return head, nil
}

func (g *MigrationGeneration) covers(start, end []byte) bool {
	h := g.transfer.job.identity
	return bytes.Compare(start, h.PhysicalStart) >= 0 &&
		(len(h.PhysicalEnd) == 0 || (len(end) > 0 && bytes.Compare(end, h.PhysicalEnd) <= 0))
}

// ScanAt bounds the two sorted candidate streams separately. Point
// resolution suppresses deleted and expired heads before counting results.
func (r GenerationReader) ScanAt(start, end []byte, limit int, ts uint64, reverse bool) ([]*KVPair, error) {
	sc, err := r.scope(ts)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || pastScanEnd(start, end) {
		return []*KVPair{}, nil
	}
	t := r.generation.transfer
	if !r.generation.covers(start, end) {
		return nil, ErrMigrationOwnership
	}
	if err := sc.store.checkMVCCReclamationScan(t.ctx, start, end); err != nil {
		return nil, err
	}
	scan := pebbleScanOptions{start: start, end: end, readTS: ts, reverse: reverse, limit: limit, keysOnly: true}
	base, err := r.baseRows(sc, scan)
	if err != nil {
		return nil, err
	}
	if ts <= r.floor {
		return base, nil
	}
	live, err := r.liveRows(sc, scan)
	if err != nil {
		return nil, err
	}
	rows := slices.Concat(base, live)
	compare := func(a, b *KVPair) int { return bytes.Compare(a.Key, b.Key) }
	slices.SortFunc(rows, compare)
	rows = slices.CompactFunc(rows, func(a, b *KVPair) bool { return bytes.Equal(a.Key, b.Key) })
	if reverse {
		slices.Reverse(rows)
	}
	return rows[:min(limit, len(rows))], nil
}

func appendGenerationScanRow(rows []*KVPair, key []byte, ts uint64, v VersionedValue, err error) ([]*KVPair, error) {
	if errors.Is(err, ErrKeyNotFound) {
		return rows, nil
	}
	if err != nil {
		return nil, err
	}
	if v.TS == 0 || v.Tombstone || (v.ExpireAt != 0 && v.ExpireAt <= ts) {
		return rows, nil
	}
	return append(rows, &KVPair{Key: bytes.Clone(key), Value: v.Value}), nil
}

func (g *MigrationGeneration) scanEvents(n uint64, reverse bool) ([]*v4.Event, error) {
	slot := n + 1
	if reverse {
		slot = g.pages - n
	}
	events, err := g.events(slot)
	if reverse {
		slices.Reverse(events)
	}
	return events, err
}

// The same key can span pages. Accumulate its newest visible-time event
// before reconciling the copied row, in either scan direction.
type generationScanCandidate struct {
	key   []byte
	event *v4.Event
}

func (c *generationScanCandidate) observe(e *v4.Event, ts uint64) {
	if e.OriginalTS <= ts && (c.event == nil || e.OriginalTS > c.event.OriginalTS) {
		c.event = e
	}
}

func (r GenerationReader) appendBaseCandidate(sc *raftEntryScope, rows []*KVPair, candidate generationScanCandidate, ts uint64) ([]*KVPair, error) {
	if candidate.event == nil {
		return rows, nil
	}
	v, err := r.headAt(sc, candidate.key, ts, candidate.event)
	return appendGenerationScanRow(rows, candidate.key, ts, v, err)
}

// The event directory is ordered by raw key. Seek using the last event
// of each page forward, or the first event of each page in reverse.
func (g *MigrationGeneration) firstScanPage(scan pebbleScanOptions) (uint64, []*v4.Event, error) {
	bound := scan.start
	if scan.reverse {
		bound = scan.end
	}
	if len(bound) == 0 {
		return 0, nil, nil
	}
	var first []*v4.Event
	low, high := uint64(0), g.pages
	for low < high {
		mid := low + (high-low)>>1
		events, err := g.scanEvents(mid, scan.reverse)
		if err != nil {
			return 0, nil, err
		}
		last := events[len(events)-1].RawKey
		if generationPageBeforeWindow(last, bound, scan.reverse) {
			low = mid + 1
		} else {
			high = mid
			first = events
		}
	}
	return low, first, nil
}

func generationPageBeforeWindow(key, bound []byte, reverse bool) bool {
	if reverse {
		return pastScanEnd(key, bound)
	}
	return beforeScanStart(key, bound)
}

func generationScanPastWindow(events []*v4.Event, scan pebbleScanOptions) bool {
	first := events[0].RawKey
	if scan.reverse {
		return beforeScanStart(first, scan.start)
	}
	return pastScanEnd(first, scan.end)
}

func (r GenerationReader) baseRows(sc *raftEntryScope, scan pebbleScanOptions) ([]*KVPair, error) {
	g := r.generation
	var rows []*KVPair
	var candidate generationScanCandidate
	first, events, err := g.firstScanPage(scan)
	if err != nil {
		sc.store.generationVerification.invalidateOnReadError(err)
		return nil, err
	}
	for n := first; n < g.pages; n++ {
		if events == nil {
			events, err = g.scanEvents(n, scan.reverse)
			if err != nil {
				sc.store.generationVerification.invalidateOnReadError(err)
				return nil, err
			}
		}
		if generationScanPastWindow(events, scan) {
			break
		}
		rows, err = r.scanBasePage(sc, scan, events, &candidate, rows)
		events = nil
		if err != nil || len(rows) == scan.limit {
			return rows, err
		}
	}
	return r.appendBaseCandidate(sc, rows, candidate, scan.readTS)
}

func (r GenerationReader) scanBasePage(sc *raftEntryScope, scan pebbleScanOptions, events []*v4.Event, candidate *generationScanCandidate, rows []*KVPair) ([]*KVPair, error) {
	for _, e := range events {
		if beforeScanStart(e.RawKey, scan.start) || pastScanEnd(e.RawKey, scan.end) {
			continue
		}
		if !bytes.Equal(candidate.key, e.RawKey) {
			var err error
			rows, err = r.appendBaseCandidate(sc, rows, *candidate, scan.readTS)
			if err != nil || len(rows) == scan.limit {
				return rows, err
			}
			*candidate = generationScanCandidate{key: e.RawKey}
		}
		candidate.observe(e, scan.readTS)
	}
	return rows, nil
}

func (r GenerationReader) liveRows(sc *raftEntryScope, scan pebbleScanOptions) ([]*KVPair, error) {
	t := r.generation.transfer
	var rows []*KVPair
	limit := scan.limit
	const pageSize = 128
	scan.limit = pageSize
	for {
		page, _, err := sc.store.scanPageInReader(t.ctx, sc.generationData(), scan)
		if err != nil {
			return nil, err
		}
		for _, row := range page {
			selected, err := t.job.includesLiveScanKey(row.Key)
			if err != nil {
				return nil, err
			}
			if !selected {
				continue
			}
			head, err := r.liveHeadAbove(sc, row.Key, scan.readTS, r.floor)
			rows, err = appendGenerationScanRow(rows, row.Key, scan.readTS, head, err)
			if err != nil || len(rows) == limit {
				return rows, err
			}
		}
		if len(page) < pageSize {
			return rows, nil
		}
		last := page[len(page)-1].Key
		if scan.reverse {
			scan.end = last
		} else {
			scan.start = append(bytes.Clone(last), 0)
		}
	}
}

func (s *v4Staging) includesLiveScanKey(key []byte) (bool, error) {
	// Receipt keys have no directly routable primary. Transaction resolution
	// reads them separately. Export still requires primary mapping.
	if bytes.HasPrefix(key, []byte(v4AttemptReceiptPrefix)) {
		return false, nil
	}
	return s.includesLiveKey(key)
}

func (s *v4Staging) includesLiveKey(key []byte) (bool, error) {
	base, delta, err := s.selectedRoutes(key, s.cut)
	return base || delta, err
}

type generationContextKey struct{}

// BindOwner confines the read choice to this indexed entry. A replayed
// transfer cannot authorize a read after the range has moved again.
func (g *MigrationGeneration) BindOwner() (context.Context, error) {
	reader, err := g.Reader()
	if err != nil {
		return nil, err
	}
	return context.WithValue(g.transfer.ctx, generationContextKey{}, reader), nil
}

func (g *MigrationGeneration) readerOwner() (MigrationOwnershipState, error) {
	t := g.transfer
	if err := t.generationScope(); err != nil {
		return MigrationOwnershipState{}, err
	}
	st, ok := t.st.(*pebbleStore)
	if !ok {
		return MigrationOwnershipState{}, ErrRaftControlScopeRequired
	}
	if sc := st.raftEntryScopeFrom(t.ctx); sc != nil && sc.generationSnapshot != nil {
		return g.appliedOwner(sc.generationOwners)
	}
	view, err := st.MigrationServingState(t.ctx)
	if err != nil {
		return MigrationOwnershipState{}, err
	}
	return g.appliedOwner(view)
}

func (g *MigrationGeneration) appliedOwner(view MigrationServingState) (MigrationOwnershipState, error) {
	h := g.transfer.job.identity
	want := MigrationOwnershipState{JobID: h.JobID, LocalGroupID: h.TargetGroupID, OwnerGroupID: h.TargetGroupID, RouteStart: h.RouteStart, RouteEnd: h.RouteEnd}
	for _, guard := range view.Readiness {
		if migrationOwnershipOverlaps(want, MigrationOwnershipState{RouteStart: guard.RouteStart, RouteEnd: guard.RouteEnd}) {
			return MigrationOwnershipState{}, ErrMigrationOwnership
		}
	}
	current := newestGenerationOwner(want, view.Ownership)
	for _, p := range view.Partitions.Partitions {
		if p.CatalogVersion >= current.CatalogVersion && migrationOwnershipOverlaps(want, MigrationOwnershipState{RouteStart: p.RouteStart, RouteEnd: p.RouteEnd}) {
			return MigrationOwnershipState{}, ErrMigrationOwnership
		}
	}
	if !sameMigrationOwnershipRange(want, current) || !g.matchesOwner(current) {
		return MigrationOwnershipState{}, ErrMigrationOwnership
	}
	return current, nil
}

func (g *MigrationGeneration) matchesOwner(current MigrationOwnershipState) bool {
	h := g.transfer.job.identity
	return MigrationOwnershipEvidenceValid(current) && current.Role == MigrationOwner && !current.Staged && current.WriteFloorKnown &&
		current.Generation == h.OwnershipGeneration && current.ConfigurationIndex == h.TargetConfigurationIndex &&
		bytes.Equal(current.DescriptorHash, h.DescriptorDigest)
}

func newestGenerationOwner(want MigrationOwnershipState, owners []MigrationOwnershipState) MigrationOwnershipState {
	var current MigrationOwnershipState
	var ambiguous bool
	for _, state := range owners {
		if !migrationOwnershipOverlaps(want, state) || state.CatalogVersion < current.CatalogVersion {
			continue
		}
		ambiguous = state.CatalogVersion == current.CatalogVersion
		current = state
	}
	if ambiguous {
		return MigrationOwnershipState{}
	}
	return current
}

func (s *pebbleStore) boundGeneration(ctx context.Context) (GenerationReader, bool) {
	if ctx == nil {
		return GenerationReader{}, false
	}
	r, ok := ctx.Value(generationContextKey{}).(GenerationReader)
	if !ok {
		return GenerationReader{}, false
	}
	if r.generation.transfer.st != s || s.raftEntryScopeFrom(ctx) != s.raftEntryScopeFrom(r.generation.transfer.ctx) {
		return GenerationReader{}, true
	}
	return r, true
}

func (r GenerationReader) latest(key []byte) (uint64, bool, error) {
	return r.commitAt(key, math.MaxUint64)
}

func (r GenerationReader) commitAt(key []byte, ts uint64) (uint64, bool, error) {
	head, err := r.HeadAt(key, ts)
	if errors.Is(err, ErrKeyNotFound) {
		return 0, false, nil
	}
	return head.TS, err == nil, err
}

func (r GenerationReader) batch(keys [][]byte, ts uint64) (map[string][]byte, error) {
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		v, err := r.GetAt(key, ts)
		if errors.Is(err, ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[string(key)] = v.Value
	}
	return out, nil
}

func (r GenerationReader) scan(start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	rows, err := r.ScanAt(start, end, limit, ts, reverse)
	if keysOnly {
		for _, row := range rows {
			row.Value = nil
		}
	}
	return rows, err
}

func (r GenerationReader) checkWrite(mutations []*KVPairMutation, ts uint64) error {
	if _, err := r.scope(math.MaxUint64); err != nil {
		return err
	}
	if ts <= r.floor {
		return ErrMigrationOwnership
	}
	for _, m := range mutations {
		owned, err := r.generation.transfer.job.includesLiveKey(m.Key)
		if err != nil || !owned {
			return errors.Join(ErrMigrationOwnership, err)
		}
	}
	return nil
}
