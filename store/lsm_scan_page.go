package store

import (
	"bytes"
	"context"
	"iter"
	"math"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type pebbleScanOptions struct {
	start, end        []byte
	limit, workLimit  int
	readTS            uint64
	reverse, keysOnly bool
	lastCandidate     *[]byte
	legacyWork        *int
}

type pebbleScanPage struct {
	rows           []*KVPair
	lookup         *pebble.Iterator
	seek           []byte
	upper          []byte
	previous       []byte
	repeated       int
	limit          int
	ts             uint64
	reverse        bool
	keysOnly       bool
	candidatesOnly bool
	legacyWork     *int
}

func (s *pebbleStore) scanOrderedPage(ctx context.Context, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	if r, ok := s.boundGeneration(ctx); ok {
		return r.scan(start, end, limit, ts, reverse, keysOnly)
	}
	if limit <= 0 {
		return []*KVPair{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, err
	}
	// Start from the active Raft batch when the scan must include earlier
	// staged writes in that entry.
	var reader pebble.Reader
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		reader = scope.batch
	} else {
		snapshot := s.db.NewSnapshot()
		defer snapshot.Close()
		reader = snapshot
	}
	return s.scanOrderedPageFromReader(ctx, reader, start, end, limit, ts, s.effectiveMinRetainedTS(), reverse, keysOnly)
}

func (s *pebbleStore) scanOrderedPageInSnapshot(ctx context.Context, reader pebble.Reader, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	rows, _, err := s.scanPageInReader(ctx, reader, pebbleScanOptions{
		start: start, end: end, limit: limit, readTS: ts, reverse: reverse, keysOnly: keysOnly,
	})
	return rows, err
}

func (s *pebbleStore) scanPageWithPhysicalLimit(ctx context.Context, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	if _, ok := s.boundGeneration(ctx); ok {
		return nil, false, ErrNotSupported
	}
	if scan.limit <= 0 || scan.workLimit <= 0 {
		return []*KVPair{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, false, err
	}
	return s.scanPhysicalPageFromReader(ctx, s.raftEntryReader(ctx), scan, s.effectiveMinRetainedTS())
}

func (s *pebbleStore) scanPhysicalPageFromReader(ctx context.Context, reader pebble.Reader, scan pebbleScanOptions, minRetainedTS uint64) ([]*KVPair, bool, error) {
	if scan.limit <= 0 || scan.workLimit <= 0 {
		return []*KVPair{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if err := s.checkMVCCReclamationScan(ctx, scan.start, scan.end); err != nil {
		return nil, false, err
	}
	if readTSCompacted(scan.readTS, minRetainedTS) {
		return nil, false, ErrReadTSCompacted
	}

	return s.scanPageInReader(ctx, reader, scan)
}

func (s *pebbleStore) scanPageInReader(ctx context.Context, reader pebble.Reader, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	if pastScanEnd(scan.start, scan.end) {
		return []*KVPair{}, false, nil
	}
	if s.keys == pebbleMemComparableKeys {
		return s.scanMemComparable(ctx, reader, scan)
	}
	return s.scanLegacyPage(ctx, reader, scan)
}

func (s *pebbleStore) scanLegacyPage(ctx context.Context, reader pebble.Reader, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	start, end := scan.start, scan.end
	// An empty start includes the whole lower range. A nil bound also
	// avoids Pebble's invariant checks indexing a zero-length seek key.
	if len(start) == 0 {
		start = nil
	}
	opts := &pebble.IterOptions{LowerBound: start, UpperBound: end}
	if scan.workLimit == 0 && !scan.reverse && scan.readTS != math.MaxUint64 {
		// Check each point's own timestamp. Seeking over a key's future
		// versions could also skip a visible extension of that key.
		opts.SkipPoint = func(raw []byte) bool {
			_, version := decodeKeyView(raw)
			return version > scan.readTS
		}
	}
	iter, err := reader.NewIter(opts)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer iter.Close()
	// Batch.NewIter can capture a new DB sequence number on each call.
	// Clone the primary iterator with unbounded options for exact lookups
	// and page-end prefix recovery in the same DB and batch view.
	lookup, err := iter.CloneWithContext(ctx, pebble.CloneOptions{IterOptions: &pebble.IterOptions{}})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer lookup.Close()

	page := pebbleScanPage{
		lookup: lookup, limit: scan.limit, ts: scan.readTS, reverse: scan.reverse, keysOnly: scan.keysOnly, legacyWork: scan.legacyWork,
	}
	if scan.workLimit > 0 {
		scan.start = start
		return s.scanLegacyPhysicalPage(ctx, iter, &page, scan)
	}
	page.rows = make([]*KVPair, 0, boundedScanResultCapacity(scan.limit))
	if err := s.fillScanPage(ctx, iter, &page, start, end); err != nil {
		return nil, false, err
	}
	return page.rows, false, nil
}

const physicalScanCandidateBatchSize = 64

func (s *pebbleStore) scanLegacyPhysicalPage(ctx context.Context, iter *pebble.Iterator, page *pebbleScanPage, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	page.candidatesOnly = true
	rows := make([]*KVPair, 0, boundedScanResultCapacity(min(scan.limit, scan.workLimit)))
	for budget := scan.workLimit; ; {
		// Discover distinct keys even if all their versions are invisible.
		// Use one lookahead at the budget boundary. When the visible limit
		// is small, refill in batches rather than scanning the full budget.
		page.limit = min(max(scan.limit-len(rows), physicalScanCandidateBatchSize), budget)
		if page.limit == budget && budget < math.MaxInt {
			page.limit++
		}
		page.rows = page.rows[:0]
		page.previous = page.previous[:0]
		page.repeated = 0
		page.ts = math.MaxUint64
		if err := s.fillScanPage(ctx, iter, page, scan.start, scan.end); err != nil {
			return nil, false, err
		}
		var err error
		rows, err = s.appendPhysicalScanRows(ctx, page, scan, budget, rows)
		if err != nil {
			return nil, false, err
		}
		count := len(page.rows)
		scan.noteLegacyPhysicalCandidate(page.rows, budget)
		if len(rows) == scan.limit || count < page.limit {
			return rows, false, nil
		}
		if count > budget {
			return rows, true, nil
		}

		budget -= count
		last := page.rows[count-1].Key
		if scan.reverse {
			scan.end = last
		} else {
			scan.start = append(bytes.Clone(last), 0) // Exclude last but include its extensions.
		}
		iter.SetBounds(scan.start, scan.end)
	}
}

func (scan pebbleScanOptions) noteLegacyPhysicalCandidate(rows []*KVPair, budget int) {
	if len(rows) != 0 {
		scan.notePhysicalCandidate(rows[min(budget, len(rows))-1].Key)
	}
}

func (scan pebbleScanOptions) notePhysicalCandidate(key []byte) {
	if scan.lastCandidate != nil {
		*scan.lastCandidate = bytes.Clone(key)
	}
}

// Resolve only admitted candidates in logical order, using the same view
// that discovered them.
func (s *pebbleStore) appendPhysicalScanRows(ctx context.Context, page *pebbleScanPage, scan pebbleScanOptions, budget int, rows []*KVPair) ([]*KVPair, error) {
	page.ts = scan.readTS
	for _, candidate := range page.rows[:min(budget, len(page.rows))] {
		if err := ctx.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		current, err := page.visibleVersion(ctx, candidate.Key)
		if err != nil {
			return nil, err
		}
		if current == nil {
			continue
		}
		row, err := s.processFoundValue(current, candidate.Key, scan.readTS)
		if err != nil {
			return nil, err
		}
		if row != nil {
			rows = append(rows, row)
			if len(rows) == scan.limit {
				break
			}
		}
	}
	return rows, nil
}

func (s *pebbleStore) fillScanPage(ctx context.Context, iter *pebble.Iterator, page *pebbleScanPage, start, end []byte) error {
	first, step := scanIteration(iter, page.reverse)
	for valid := first(); valid; {
		if err := page.legacyStep(ctx); err != nil {
			return errors.WithStack(err)
		}
		raw := iter.Key()
		if page.reachedTail(raw) {
			if page.reverse {
				break
			}
			// At the page tail, only its proper prefixes can sort
			// earlier logically and still be ahead physically.
			tail := page.rows[len(page.rows)-1].Key
			return s.scanPagePrefixes(ctx, page, start, tail, raw)
		}
		if err := s.addPhysicalScanRow(ctx, page, iter, start); err != nil {
			return err
		}
		if page.repeated == scanVersionSkipThreshold {
			page.repeated++ // Try once per run, including when the probe falls back.
			next, skipped, err := page.skipResolvedVersions(ctx, iter, start, end)
			if err != nil {
				return err
			}
			if skipped {
				valid = next
				continue
			}
		}
		valid = step()
	}
	if err := errors.Join(iter.Error(), ctx.Err()); err != nil {
		return errors.WithStack(err)
	}
	return s.scanEndPrefixes(ctx, page, start, end)
}

func scanIteration(iter *pebble.Iterator, reverse bool) (first, step func() bool) {
	if reverse {
		return iter.Last, iter.Prev
	}
	return iter.First, iter.Next
}

func (s *pebbleStore) scanEndPrefixes(ctx context.Context, page *pebbleScanPage, start, end []byte) error {
	if len(end) == 0 {
		return nil
	}
	// The first physical key beyond the iterator bound can rule out
	// additional prefixes without seeking separately for each one.
	if !page.lookup.SeekGE(end) {
		return errors.WithStack(page.lookup.Error())
	}
	return s.scanPagePrefixes(ctx, page, start, end, bytes.Clone(page.lookup.Key()))
}

func (p *pebbleScanPage) reachedTail(raw []byte) bool {
	if len(p.rows) < p.limit {
		return false
	}
	cmp := bytes.Compare(raw, p.rows[len(p.rows)-1].Key)
	if p.reverse {
		// Each physical key is greater than its own raw user key.
		return cmp < 0
	}
	return cmp >= 0
}

func (s *pebbleStore) addPhysicalScanRow(ctx context.Context, page *pebbleScanPage, iter *pebble.Iterator, start []byte) error {
	raw := iter.Key()
	if isPebbleMetaKey(raw) {
		return nil
	}
	key, version := decodeKeyView(raw)
	if key == nil || beforeScanStart(key, start) {
		return nil
	}
	previousKey, _ := decodeKeyView(page.previous)
	if previousKey != nil && bytes.Equal(previousKey, key) {
		page.repeated++
		return nil // The visible version was resolved at the start of this run.
	}
	page.repeated = 0
	current := iter
	if !page.candidatesOnly && !page.canUseScanVersion(previousKey, key, version) {
		current = nil
	}
	page.previous = append(page.previous[:0], raw...)
	return s.addScanPageRow(ctx, page, current, key)
}

func (p *pebbleScanPage) canUseScanVersion(previousKey, key []byte, version uint64) bool {
	if p.reverse || version > p.ts {
		return false
	}
	if version == p.ts || p.previous == nil {
		return true
	}
	if !bytes.HasPrefix(previousKey, key) && !bytes.HasPrefix(key, previousKey) {
		return true
	}
	// With prefix overlap a newer visible version could have interleaved
	// earlier. A seek point past the previous run rules that out.
	p.seek = appendEncodedKey(p.seek, key, p.ts)
	return bytes.Compare(p.seek, p.previous) > 0
}

// Only proper prefixes below key and at or above start can be in the page.
// Their physical encodings can reach physicalBound only when they share
// its bytes up to the timestamp suffix.
func (s *pebbleStore) scanPagePrefixes(ctx context.Context, page *pebbleScanPage, start, key, physicalBound []byte) error {
	first := scanCommonPrefixLen(start, key)
	if first < len(start) {
		first++ // key sorts after start at the first differing byte.
	}
	end := min(len(key), scanCommonPrefixLen(key, physicalBound)+1)
	if first >= end {
		return nil
	}

	var suffix [timestampSize]byte
	fillEncodedKey(suffix[:], nil, page.ts)
	// Probe in physical order so that the first record after a seek can
	// also rule out later candidates whose visit would fall in the same gap.
	lengths := scanPrefixProbeLengths(key, suffix[:], first, end)
	return s.scanPagePrefixVersions(ctx, page, key, physicalBound, suffix[:], lengths)
}

const scanMaxTimestampSuffix = "\xff\xff\xff\xff\xff\xff\xff\xff"

func scanPrefixProbeLengths(key, suffix []byte, first, end int) iter.Seq[int] {
	// If every extra byte sorts before the timestamp suffix, the longer
	// prefix always starts earlier. Walk it without allocating a sort buffer.
	if end-first == 1 || slices.Max(key[first:end-1]) < suffix[0] {
		return func(yield func(int) bool) {
			for n := end - 1; n >= first; n-- {
				if !yield(n) {
					return
				}
			}
		}
	}
	lengths := make([]int, end-first)
	for i := range lengths {
		lengths[i] = first + i
	}
	slices.SortFunc(lengths, func(i, j int) int {
		if i < j {
			return compareScanPrefixStarts(key[i:j], suffix)
		}
		return -compareScanPrefixStarts(key[j:i], suffix)
	})
	return slices.Values(lengths)
}

// Compare the start of the shorter prefix's range against that of the
// longer prefix. The bytes they share before extra cannot affect the order.
func compareScanPrefixStarts(extra, suffix []byte) int {
	n := min(len(extra), len(suffix))
	if cmp := bytes.Compare(suffix[:n], extra[:n]); cmp != 0 {
		return cmp
	}
	return bytes.Compare(suffix[n:], suffix)
}

func (s *pebbleStore) scanPagePrefixVersions(ctx context.Context, page *pebbleScanPage, key, physicalBound, suffix []byte, lengths iter.Seq[int]) error {
	var raw []byte
	var common int
	for n := range lengths {
		if err := page.legacyStep(ctx); err != nil {
			return errors.WithStack(err)
		}
		if bytes.Compare([]byte(scanMaxTimestampSuffix), physicalBound[n:]) < 0 {
			continue
		}
		if raw == nil || compareScanPrefixToPhysical(key[:n], suffix, raw, common) > 0 {
			page.seek = appendEncodedKey(page.seek, key[:n], page.ts)
			if !page.lookup.SeekGE(page.seek) {
				return errors.WithStack(page.lookup.Error())
			}
			raw = page.lookup.Key()
			common = scanCommonPrefixLen(key, raw)
		}
		if compareScanPrefixToPhysical(key[:n], []byte(scanMaxTimestampSuffix), raw, common) < 0 {
			continue
		}
		var current *pebble.Iterator
		if scanPhysicalVersionMatches(raw, key[:n]) {
			current = page.lookup
		} else {
			// An interleaved key can make exact lookup advance the iterator.
			// Its next position would no longer establish an empty range.
			raw = nil
		}
		if err := s.addScanPageRow(ctx, page, current, key[:n]); err != nil {
			return err
		}
	}
	return nil
}

func compareScanPrefixToPhysical(prefix, suffix, raw []byte, common int) int {
	// common is the shared length of the full logical bound and raw. Reuse
	// it for every shorter candidate instead of comparing its prefix bytes.
	if common >= len(prefix) {
		return bytes.Compare(suffix, raw[len(prefix):])
	}
	if common == len(raw) {
		return 1
	}
	return int(prefix[common]) - int(raw[common])
}

func scanCommonPrefixLen(left, right []byte) int {
	n := min(len(left), len(right))
	for i := range n {
		if left[i] != right[i] {
			return i
		}
	}
	return n
}

func (s *pebbleStore) addScanPageRow(ctx context.Context, page *pebbleScanPage, current *pebble.Iterator, key []byte) error {
	index, keep := page.position(key)
	if !keep {
		return nil
	}
	if current == nil {
		var err error
		current, err = page.visibleVersion(ctx, key)
		if err != nil || current == nil {
			return err
		}
	}
	row, err := s.scanPageRow(current, key, page)
	if err != nil || row == nil {
		return err
	}

	if len(page.rows) < page.limit {
		page.rows = append(page.rows, nil)
	}
	copy(page.rows[index+1:], page.rows[index:])
	page.rows[index] = row
	return nil
}

func (s *pebbleStore) scanPageRow(iter *pebble.Iterator, key []byte, page *pebbleScanPage) (*KVPair, error) {
	if page.candidatesOnly {
		return &KVPair{Key: bytes.Clone(key)}, nil
	}
	if !page.keysOnly {
		return s.processFoundValue(iter, bytes.Clone(key), page.ts)
	}
	visible, err := s.foundValueVisible(iter, page.ts)
	if err != nil || !visible {
		return nil, err
	}
	return &KVPair{Key: bytes.Clone(key)}, nil
}

func (p *pebbleScanPage) position(key []byte) (int, bool) {
	n := len(p.rows)
	if n == 0 || p.compare(p.rows[n-1], key) < 0 {
		return n, n < p.limit
	}
	i, found := slices.BinarySearchFunc(p.rows, key, p.compare)
	return i, !found
}

func (p *pebbleScanPage) compare(row *KVPair, key []byte) int {
	if p.reverse {
		return bytes.Compare(key, row.Key)
	}
	return bytes.Compare(row.Key, key)
}

// visibleVersion resolves an exact key even if extensions interleave with
// MVCC versions of that key on disk. The caller handles tombstones and TTL.
func (p *pebbleScanPage) visibleVersion(ctx context.Context, key []byte) (*pebble.Iterator, error) {
	p.seek = appendEncodedKey(p.seek, key, p.ts)
	p.upper = appendEncodedKey(p.upper, key, 0)
	for valid := p.lookup.SeekGE(p.seek); valid; valid = p.lookup.Next() {
		if err := p.legacyStep(ctx); err != nil {
			return nil, errors.WithStack(err)
		}
		raw := p.lookup.Key()
		if bytes.Compare(raw, p.upper) > 0 {
			break
		}
		if scanPhysicalVersionMatches(raw, key) {
			return p.lookup, nil
		}
	}
	return nil, errors.WithStack(p.lookup.Error())
}

func scanPhysicalVersionMatches(raw, key []byte) bool {
	return len(raw) == encodedKeyLen(key) && bytes.HasPrefix(raw, key) && !isPebbleMetaKey(raw)
}

func (p *pebbleScanPage) legacyStep(ctx context.Context) error {
	if p.legacyWork == nil {
		return errors.WithStack(ctx.Err())
	}
	if *p.legacyWork <= 0 {
		return errors.WithStack(ErrV4TxnLockScanBudget)
	}
	*p.legacyWork--
	return errors.WithStack(ctx.Err())
}
