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
	// Keys below the logical end whose physical encodings cross the
	// exclusive iterator bound must be proper prefixes of end.
	return s.scanPagePrefixes(ctx, page, start, end, end)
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

func (s *pebbleStore) scanPagePrefixes(ctx context.Context, page *pebbleScanPage, start, key, physicalBound []byte) error {
	for i := range len(key) {
		prefix := key[:i]
		if beforeScanStart(prefix, start) {
			continue
		}
		// Timestamp zero gives the largest possible physical encoding.
		page.upper = appendEncodedKey(page.upper, prefix, 0)
		if bytes.Compare(page.upper, physicalBound) < 0 {
			continue
		}
		if err := s.addScanPageRow(ctx, page, nil, prefix); err != nil {
			return err
		}
	}
	return nil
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
