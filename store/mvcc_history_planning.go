package store

import (
	"bytes"
	"context"
	"math"

	"github.com/bootjp/elastickv/internal/s3keys"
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
	cut                      uint64
	lookups                  *int
	skipPeerLocalBlobs       bool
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
func (s *pebbleStore) walkHistoryVersions(ctx context.Context, start, end, cursor []byte, bounds *historyPlanBounds,
	visit func(MVCCVersion) (nextKey, stop bool, err error),
) (bool, error) {
	if bounds.maxRows <= 0 || bounds.maxBytes == 0 {
		return false, errors.WithStack(ErrInvalidExportBudget)
	}
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return false, err
	}
	scan, err := s.db.NewIter(nil)
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer scan.Close()
	lookup, err := scan.Clone(pebble.CloneOptions{})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer lookup.Close()

	key, ceiling, err := s.firstHistoryKey(ctx, scan, lookup, start, pos, bounds)
	if err != nil {
		return false, err
	}
	return s.walkHistoryKeys(ctx, scan, lookup, key, ceiling, end, bounds, visit)
}

func (s *pebbleStore) walkHistoryKeys(ctx context.Context, scan, lookup *pebble.Iterator, key []byte, ceiling uint64,
	end []byte, bounds *historyPlanBounds, visit func(MVCCVersion) (nextKey, stop bool, err error),
) (bool, error) {
	var err error
	for key != nil && !pastScanEnd(key, end) {
		if bounds.skipPeerLocalBlobs && bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix)) {
			key, err = s.nextHistoryKeyWithin(ctx, scan, lookup, PrefixScanEnd([]byte(s3keys.ChunkBlobPrefix)), bounds.keyLimit())
		} else {
			stop, visitErr := s.walkHistoryKey(ctx, lookup, key, ceiling, bounds, visit)
			if stop || visitErr != nil {
				return false, visitErr
			}
			key, err = s.nextHistoryKeyWithin(ctx, scan, lookup, append(key, 0), bounds.keyLimit())
		}
		if err != nil {
			return false, err
		}
		ceiling = bounds.historyCeiling()
	}
	return true, errors.Join(scan.Error(), lookup.Error(), ctx.Err())
}

func (b *historyPlanBounds) historyCeiling() uint64 {
	if b.cut != 0 {
		return b.cut
	}
	return math.MaxUint64
}

func (s *pebbleStore) firstHistoryKey(ctx context.Context, scan, lookup *pebble.Iterator, start []byte, pos exportCursorPosition, bounds *historyPlanBounds) ([]byte, uint64, error) {
	if pos.hasKey {
		return bytes.Clone(pos.key), min(pos.commitTS-1, bounds.historyCeiling()), nil
	}
	key, err := s.nextHistoryKeyWithin(ctx, scan, lookup, start, bounds.keyLimit())
	return key, bounds.historyCeiling(), err
}

func (s *pebbleStore) walkHistoryKey(ctx context.Context, it *pebble.Iterator, key []byte, ceiling uint64,
	bounds *historyPlanBounds, visit func(MVCCVersion) (bool, bool, error),
) (bool, error) {
	for ceiling != 0 {
		found, err := s.seekBudgetedHistoryVersion(ctx, it, key, ceiling, bounds.keyLimit())
		if err != nil || !found {
			return false, err
		}
		ts, _ := s.keys.exactVersion(it.Key(), key)
		if ts == 0 {
			// Timestamp zero is a control slot outside history plans and cursors.
			break
		}
		bounds.scanned += versionExportSize(key, len(it.Value()))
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

// prefixLimit bounds the v1 proper-prefix lookups for callers that skip
// longer logical keys. The physical scan candidate may still be longer.
func (s *pebbleStore) nextHistoryKeyWithPrefixLimit(ctx context.Context, scan, lookup *pebble.Iterator, lower []byte, prefixLimit int) ([]byte, error) {
	return s.nextHistoryKeyWithin(ctx, scan, lookup, lower, nextHistoryKeyLimit{prefix: prefixLimit})
}

type nextHistoryKeyLimit struct {
	prefix             int
	left               *int
	cut                uint64
	skipPeerLocalBlobs bool
}

func (b *historyPlanBounds) keyLimit() nextHistoryKeyLimit {
	return nextHistoryKeyLimit{prefix: math.MaxInt, left: b.lookups, cut: b.historyCeiling(), skipPeerLocalBlobs: b.skipPeerLocalBlobs}
}

func (l nextHistoryKeyLimit) take() error {
	if l.left == nil {
		return nil
	}
	if *l.left == 0 {
		return ErrInvalidExportBudget
	}
	*l.left--
	return nil
}

func (s *pebbleStore) nextHistoryKeyWithin(ctx context.Context, scan, lookup *pebble.Iterator, lower []byte, limit nextHistoryKeyLimit) ([]byte, error) {
	seek := s.keys.prefixStart(lower)
	if s.keys == pebbleMemComparableKeys {
		seek = s.keys.versionStart(lower)
	}
	for ok := scan.SeekGE(seek); ok; ok = scan.Next() {
		if err := limit.take(); err != nil {
			return nil, err
		}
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
			return s.firstLegacyHistoryPrefix(ctx, lookup, key, lower, limit)
		}
		return bytes.Clone(key), nil
	}
	return nil, errors.WithStack(scan.Error())
}

// Any earlier in-range logical key must be a proper prefix of the candidate.
// Otherwise all its physical versions would sort before the candidate row.
func (s *pebbleStore) firstLegacyHistoryPrefix(ctx context.Context, lookup *pebble.Iterator, key, lower []byte, limit nextHistoryKeyLimit) ([]byte, error) {
	prefixLimit := min(len(key), limit.prefix)
	if limit.skipPeerLocalBlobs && bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix)) {
		prefixLimit = min(prefixLimit, len(s3keys.ChunkBlobPrefix))
	}
	for n := range prefixLimit {
		if err := limit.take(); err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, errors.WithStack(ctx.Err())
		}
		prefix := key[:n]
		if bytes.Compare(prefix, lower) < 0 {
			continue
		}
		ceiling := limit.cut
		if ceiling == 0 {
			ceiling = math.MaxUint64
		}
		found, err := s.seekBudgetedHistoryVersion(ctx, lookup, prefix, ceiling, limit)
		if err != nil {
			return nil, err
		}
		if found {
			return bytes.Clone(prefix), nil
		}
	}
	return bytes.Clone(key), nil
}

// Both a legacy prefix probe and a version seek can advance through versions
// of other keys whose physical encodings interleave with the selected key.
func (s *pebbleStore) seekBudgetedHistoryVersion(ctx context.Context, it *pebble.Iterator, key []byte,
	ts uint64, limit nextHistoryKeyLimit,
) (bool, error) {
	if limit.left == nil {
		found := s.seekLogicalVersion(it, key, ts)
		return found, errors.WithStack(it.Error())
	}
	seek, end := s.keys.pointBounds(key, ts)
	for valid := it.SeekGE(seek); valid && (end == nil || bytes.Compare(it.Key(), end) < 0); {
		raw := it.Key()
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		if err := limit.take(); err != nil {
			return false, err
		}
		if _, found := s.keys.exactVersion(raw, key); found {
			return true, nil
		}
		next := s.legacyHistoryBlobSeek(raw, len(seek), limit)
		if next != nil {
			valid = it.SeekGE(next)
		} else {
			valid = it.Next()
		}
	}
	return false, errors.WithStack(it.Error())
}

// A legacy point key has a fixed encoded length. No point key of that
// length can sort between an extension of its exact-length prefix and the
// end of that prefix's physical subtree. A shorter point key can skip the
// entire blob namespace. Preserve exact-length rows before skipping.
func (s *pebbleStore) legacyHistoryBlobSeek(raw []byte, pointLen int, limit nextHistoryKeyLimit) []byte {
	if s.keys != pebbleLegacyKeys || !limit.skipPeerLocalBlobs || len(raw) <= pointLen {
		return nil
	}
	prefix := []byte(s3keys.ChunkBlobPrefix)
	if !bytes.HasPrefix(raw, prefix) {
		return nil
	}
	return PrefixScanEnd(raw[:max(pointLen, len(prefix))])
}
