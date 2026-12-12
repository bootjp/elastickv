package store

import (
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// ExactTxnCleanupRecord reads the latest visible version of an exact key. The
// general point read can encounter an extension of the key first because the
// MVCC timestamp is appended without a delimiter.
func (s *pebbleStore) ExactTxnCleanupRecord(ctx context.Context, key []byte) (_ []byte, _ uint64, err error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, 0, err
	}
	defer s.dbMu.RUnlock()
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(key), UpperBound: s.keys.versionEnd(key),
	})
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	iter.First()
	version, found, err := s.keys.seekInternalRecordVersion(ctx, iter, key)
	if err != nil || !found {
		return nil, 0, err
	}
	value, err := s.readVisibleVersion(ctx, iter, key, math.MaxUint64, nil)
	if errors.Is(err, ErrKeyNotFound) {
		return nil, 0, nil
	}
	return value, version, errors.WithStack(err)
}
