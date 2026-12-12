package store

import (
	"bytes"
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// ValidateMVCCHistoryCursorForRange accepts only cursors emitted by exact
// logical history jobs, independent of the current physical key format.
func ValidateMVCCHistoryCursorForRange(cursor, start, end []byte) error {
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return err
	}
	return validateExportCursorPositionForRange(pos, start, end)
}

func decodeMVCCHistoryCursor(cursor []byte) (exportCursorPosition, error) {
	pos, err := decodeExportCursor(cursor)
	if err != nil || !validMVCCPlanStartCursor(pos) {
		return exportCursorPosition{}, errors.Join(ErrInvalidExportCursor, err)
	}
	return pos, nil
}

// Bound the base64-encoded references separately. Promotion records at most
// two keys per row, and the digests and cursors also take space in the entry.
const historyPlanMaxKeyBytes = 16 << 20

// historyPlanBounds accounts for logical row sizes. The scan budget is a
// local yield point once an emitted cursor exists. A sparse tail may need
// to read further to prove that there is no next eligible row.
type historyPlanBounds struct {
	maxRows                  int
	maxBytes, maxScan        uint64
	rows                     int
	bytes, scanned, keyBytes uint64
	next                     []byte
}

func (b *historyPlanBounds) valid() bool {
	return b == nil || (b.maxRows > 0 && b.maxBytes > 0)
}

func (b *historyPlanBounds) add(row MVCCVersion) (bool, error) {
	size := versionExportSize(row.Key, len(row.Value))
	keySize := lenAsUint64(len(row.Key))
	if b.rows == b.maxRows || keySize > historyPlanMaxKeyBytes-b.keyBytes {
		return false, nil
	}
	if b.rows > 0 && (size > b.maxBytes-b.bytes || (b.maxScan != 0 && b.scanned >= b.maxScan)) {
		return false, nil
	}
	if size > b.maxBytes {
		return false, errors.WithStack(ErrInvalidExportBudget)
	}
	b.rows++
	b.bytes += size
	b.keyBytes += keySize
	b.next = pebbleMemComparableKeys.encodeExportCursor(row.Key, row.CommitTS, exportCursorTagEmitted)
	return true, nil
}

// walkHistoryVersions walks exact logical versions in cursor order. The
// visitor can skip the rest of a key when its older versions are irrelevant.
// Pass nil bounds when the visitor budgets examined positions itself.
func (s *pebbleStore) walkHistoryVersions(ctx context.Context, start, end, cursor []byte, bounds *historyPlanBounds,
	visit func(MVCCVersion) (nextKey, stop bool, err error),
) (bool, error) {
	return s.walkHistoryVersionsWith(ctx, s.db, start, end, cursor, bounds, visit)
}

func (s *pebbleStore) walkHistoryVersionsWith(ctx context.Context, reader pebble.Reader, start, end, cursor []byte, bounds *historyPlanBounds,
	visit func(MVCCVersion) (nextKey, stop bool, err error),
) (bool, error) {
	if !bounds.valid() {
		return false, errors.WithStack(ErrInvalidExportBudget)
	}
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return false, err
	}
	scan, err := reader.NewIter(nil)
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer scan.Close()
	lookup, err := scan.Clone(pebble.CloneOptions{})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer lookup.Close()

	key, ceiling, err := s.firstHistoryKey(ctx, scan, lookup, start, pos)
	if err != nil {
		return false, err
	}
	return s.walkHistoryKeys(ctx, scan, lookup, key, ceiling, end, bounds, visit)
}

func (s *pebbleStore) walkHistoryKeys(ctx context.Context, scan, lookup *pebble.Iterator, key []byte, ceiling uint64,
	end []byte, bounds *historyPlanBounds, visit func(MVCCVersion) (nextKey, stop bool, err error),
) (bool, error) {
	for key != nil && !pastScanEnd(key, end) {
		stop, err := s.walkHistoryKey(ctx, lookup, key, ceiling, bounds, visit)
		if stop || err != nil {
			return false, err
		}
		key, err = s.nextHistoryKey(ctx, scan, lookup, append(key, 0))
		if err != nil {
			return false, err
		}
		ceiling = math.MaxUint64
	}
	return true, errors.Join(scan.Error(), lookup.Error(), ctx.Err())
}

func (s *pebbleStore) firstHistoryKey(ctx context.Context, scan, lookup *pebble.Iterator, start []byte, pos exportCursorPosition) ([]byte, uint64, error) {
	if pos.hasKey {
		return bytes.Clone(pos.key), pos.commitTS - 1, nil
	}
	key, err := s.nextHistoryKey(ctx, scan, lookup, start)
	return key, math.MaxUint64, err
}

func (s *pebbleStore) walkHistoryKey(ctx context.Context, it *pebble.Iterator, key []byte, ceiling uint64,
	bounds *historyPlanBounds, visit func(MVCCVersion) (bool, bool, error),
) (bool, error) {
	for ceiling != 0 && s.seekLogicalVersion(it, key, ceiling) {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		ts, _ := s.keys.exactVersion(it.Key(), key)
		if ts == 0 {
			// Timestamp zero is a control slot outside history plans and cursors.
			break
		}
		if bounds != nil {
			bounds.scanned += versionExportSize(key, len(it.Value()))
		}
		row, err := s.decodeExportedPebbleVersion(it, key, ts, 0)
		if err != nil {
			return false, err
		}
		nextKey, stop, err := visit(row)
		if nextKey || stop || err != nil {
			return stop, err
		}
		ceiling = ts - 1
	}
	return false, errors.WithStack(it.Error())
}

func (s *pebbleStore) nextHistoryKey(ctx context.Context, scan, lookup *pebble.Iterator, lower []byte) ([]byte, error) {
	return s.nextHistoryKeyWithPrefixLimit(ctx, scan, lookup, lower, math.MaxInt)
}

// prefixLimit bounds the v1 proper-prefix lookups for callers that skip
// longer logical keys. The physical scan candidate may still be longer.
func (s *pebbleStore) nextHistoryKeyWithPrefixLimit(ctx context.Context, scan, lookup *pebble.Iterator, lower []byte, prefixLimit int) ([]byte, error) {
	seek := s.keys.prefixStart(lower)
	if s.keys == pebbleMemComparableKeys {
		seek = s.keys.versionStart(lower)
	}
	for ok := scan.SeekGE(seek); ok; ok = scan.Next() {
		if ctx.Err() != nil {
			return nil, errors.WithStack(ctx.Err())
		}
		if s.keys.isMeta(scan.Key()) {
			continue
		}
		key, _ := s.keys.decode(scan.Key())
		if key == nil || bytes.Compare(key, lower) < 0 {
			continue
		}
		if s.keys == pebbleLegacyKeys {
			return s.firstLegacyHistoryPrefix(ctx, lookup, key, lower, prefixLimit)
		}
		return bytes.Clone(key), nil
	}
	return nil, errors.WithStack(scan.Error())
}

// Any earlier in-range logical key must be a proper prefix of the candidate.
// Otherwise all its physical versions would sort before the candidate row.
func (s *pebbleStore) firstLegacyHistoryPrefix(ctx context.Context, lookup *pebble.Iterator, key, lower []byte, prefixLimit int) ([]byte, error) {
	for n := range min(len(key), prefixLimit) {
		if ctx.Err() != nil {
			return nil, errors.WithStack(ctx.Err())
		}
		prefix := key[:n]
		if bytes.Compare(prefix, lower) < 0 {
			continue
		}
		found := s.seekLogicalVersion(lookup, prefix, math.MaxUint64)
		if err := lookup.Error(); err != nil {
			return nil, errors.WithStack(err)
		}
		if found {
			return bytes.Clone(prefix), nil
		}
	}
	return bytes.Clone(key), nil
}
