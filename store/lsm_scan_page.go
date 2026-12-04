package store

import (
	"bytes"
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type pebbleScanPage struct {
	rows     []*KVPair
	lookup   *pebble.Iterator
	seek     []byte
	upper    []byte
	previous []byte
	limit    int
	ts       uint64
	reverse  bool
	keysOnly bool
}

func (s *pebbleStore) scanOrderedPage(ctx context.Context, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	if limit <= 0 {
		return []*KVPair{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}
	if pastScanEnd(start, end) {
		return []*KVPair{}, nil
	}

	// The scan and exact-key lookups must see the same physical snapshot,
	// including any earlier writes in the active Raft entry.
	var reader pebble.Reader
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		reader = scope.batch
	} else {
		snapshot := s.db.NewSnapshot()
		defer snapshot.Close()
		reader = snapshot
	}
	return s.scanOrderedPageInSnapshot(ctx, reader, start, end, limit, ts, reverse, keysOnly)
}

func (s *pebbleStore) scanOrderedPageInSnapshot(ctx context.Context, reader pebble.Reader, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	// An empty start includes the whole lower range. A nil bound also
	// avoids Pebble's invariant checks indexing a zero-length seek key.
	if len(start) == 0 {
		start = nil
	}
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()
	lookup, err := reader.NewIter(nil)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer lookup.Close()

	page := pebbleScanPage{
		rows: make([]*KVPair, 0, boundedScanResultCapacity(limit)), lookup: lookup,
		limit: limit, ts: ts, reverse: reverse, keysOnly: keysOnly,
	}
	if err := s.fillScanPage(ctx, iter, &page, start, end); err != nil {
		return nil, err
	}
	return page.rows, nil
}

func (s *pebbleStore) fillScanPage(ctx context.Context, iter *pebble.Iterator, page *pebbleScanPage, start, end []byte) error {
	first, step := iter.First, iter.Next
	if page.reverse {
		first, step = iter.Last, iter.Prev
	}
	for valid := first(); valid; valid = step() {
		if err := ctx.Err(); err != nil {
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
	}
	if err := iter.Error(); err != nil {
		return errors.WithStack(err)
	}
	return s.scanEndPrefixes(ctx, page, start, end)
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
		return nil // The visible version was resolved at the start of this run.
	}
	current := iter
	if !page.canUseScanVersion(previousKey, key, version) {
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

	// Size the exact lookup buffers once for the longest possible prefix.
	maxEncodedLen := encodedKeyLen(key[:end-1])
	page.seek = slices.Grow(page.seek[:0], maxEncodedLen)
	page.upper = slices.Grow(page.upper[:0], maxEncodedLen)
	const maxTimestampSuffix = "\xff\xff\xff\xff\xff\xff\xff\xff"
	for i := first; i < end; i++ {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		// Compare the virtual inverted timestamp for commit timestamp zero.
		if bytes.Compare([]byte(maxTimestampSuffix), physicalBound[i:]) < 0 {
			continue
		}
		if err := s.addScanPageRow(ctx, page, nil, key[:i]); err != nil {
			return err
		}
	}
	return nil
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
	row, err := s.scanPageRow(current, key, page.ts, page.keysOnly)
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

func (s *pebbleStore) scanPageRow(iter *pebble.Iterator, key []byte, ts uint64, keysOnly bool) (*KVPair, error) {
	if !keysOnly {
		return s.processFoundValue(iter, bytes.Clone(key), ts)
	}
	visible, err := s.foundValueVisible(iter, ts)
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
		if err := ctx.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		raw := p.lookup.Key()
		if bytes.Compare(raw, p.upper) > 0 {
			break
		}
		if len(raw) == len(p.seek) && bytes.HasPrefix(raw, key) && !isPebbleMetaKey(raw) {
			return p.lookup, nil
		}
	}
	return nil, errors.WithStack(p.lookup.Error())
}
