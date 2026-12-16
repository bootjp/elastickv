package store

import (
	"bytes"
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func (s *pebbleStore) seekVisibleVersion(iter *pebble.Iterator, key []byte, seek []byte) bool {
	// V2 groups every version of a logical key in one physical interval.
	// The iterator bounds and readVisibleVersion enforce exact-key visibility,
	// so the legacy overlap walk is unnecessary for point reads.
	if s.keys == pebbleMemComparableKeys {
		return iter.SeekGE(seek)
	}
	if s.usesLogicalMVCCRules() {
		return s.seekLogicalVersionFrom(iter, key, seek)
	}
	return iter.SeekGE(seek)
}

// seekLogicalVersion is independent of the physical clustering of versions.
// Legacy rows for an extension of key can sort between versions of key.
func (s *pebbleStore) seekLogicalVersion(iter *pebble.Iterator, key []byte, ts uint64) bool {
	return s.seekLogicalVersionFrom(iter, key, s.keys.point(key, ts))
}

func (s *pebbleStore) seekLogicalVersionFrom(iter *pebble.Iterator, key, start []byte) bool {
	end := s.keys.versionEnd(key)
	for valid := iter.SeekGE(start); valid && (end == nil || bytes.Compare(iter.Key(), end) < 0); valid = iter.Next() {
		if _, found := s.keys.exactVersion(iter.Key(), key); found {
			return true
		}
	}
	return false
}

func (s *pebbleStore) walkLogicalPrefix(iter *pebble.Iterator, del PrefixDelete, visit func([]byte) error) error {
	lower := s.keys.prefixStart(del.Prefix)
	upper := keyUpperBound(lower)
	var seen forwardScanPrefixes
	for valid := firstMaintenanceCursor(iter, lower); valid && (upper == nil || bytes.Compare(iter.Key(), upper) < 0); {
		raw := iter.Key()
		if s.keys.isMeta(raw) {
			valid = iter.Next()
			continue
		}
		key, _ := s.keys.decode(raw)
		if matchesLogicalDeletePrefix(key, del) && s.firstLogicalPrefixVersion(&seen, raw, key) {
			if err := visit(key); err != nil {
				return err
			}
		}
		if s.keys == pebbleMemComparableKeys && key != nil {
			valid = iter.SeekGE(s.keys.versionEnd(key))
		} else {
			valid = iter.Next()
		}
	}
	return errors.WithStack(iter.Error())
}

func matchesLogicalDeletePrefix(key []byte, del PrefixDelete) bool {
	return key != nil && bytes.HasPrefix(key, del.Prefix) &&
		(len(del.ExcludePrefix) == 0 || !bytes.HasPrefix(key, del.ExcludePrefix))
}

func (s *pebbleStore) firstLogicalPrefixVersion(seen *forwardScanPrefixes, raw, key []byte) bool {
	return s.keys == pebbleMemComparableKeys || !seen.visited(raw, bytes.Clone(key))
}

func (s *pebbleStore) stageLogicalDeletePrefixes(ctx context.Context, iter *pebble.Iterator, batch *pebble.Batch, deletes []PrefixDelete, commitTS uint64) error {
	lookup, err := iter.Clone(pebble.CloneOptions{IterOptions: &pebble.IterOptions{}})
	if err != nil {
		return errors.WithStack(err)
	}
	defer lookup.Close()
	tombstone := encodeValue(nil, true, 0, encStateCleartext)
	for _, del := range deletes {
		err := s.walkLogicalPrefix(iter, del, func(key []byte) error {
			if !s.seekLogicalVersion(lookup, key, commitTS) {
				return errors.WithStack(lookup.Error())
			}
			live, err := s.foundValueVisible(ctx, lookup, commitTS)
			if err != nil || !live {
				return err
			}
			if err := s.versionRetirementFor(ctx).validateWrite(key, nil, commitTS); err != nil {
				return err
			}
			physical, err := s.encodeReclamationCheckedVersion(key, commitTS)
			if err != nil {
				return err
			}
			return errors.WithStack(batch.Set(physical, tombstone, nil))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *pebbleStore) logicalLatestCommitTS(iter *pebble.Iterator, key []byte) (uint64, bool, error) {
	if !s.seekLogicalVersion(iter, key, math.MaxUint64) {
		return 0, false, errors.WithStack(iter.Error())
	}
	_, ts := s.keys.decode(iter.Key())
	return ts, true, nil
}
