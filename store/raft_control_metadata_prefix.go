package store

import (
	"context"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// HasRaftControlMetadataPrefix reports whether the current entry view contains
// a readable control row with this logical key prefix.
func (s *pebbleStore) HasRaftControlMetadataPrefix(ctx context.Context, prefix []byte) (bool, error) {
	rawPrefix, err := raftControlKey(prefix)
	if err != nil {
		return false, s.failControlRead(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return false, s.failControlRead(ctx, errors.WithStack(err))
	}
	if err := s.lockOpenDB(); err != nil {
		return false, s.failControlRead(ctx, err)
	}
	defer s.dbMu.RUnlock()

	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		if scope.failed != nil {
			return false, scope.failed
		}
		if scope.db != s.db {
			return false, scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
		}
	}
	physical := s.keys.meta(rawPrefix)
	iter, err := s.raftEntryReader(ctx).NewIterWithContext(ctx, &pebble.IterOptions{
		LowerBound: physical, UpperBound: PrefixScanEnd(physical),
	})
	if err != nil {
		return false, s.failControlRead(ctx, errors.WithStack(err))
	}
	found := iter.First()
	if found {
		err = s.validateControlIteratorValue(iter)
	}
	// Close also reports accumulated seek errors on an invalid iterator.
	if err := errors.Join(err, errors.WithStack(iter.Close())); err != nil {
		return false, s.failControlRead(ctx, err)
	}
	return found, nil
}

func (s *pebbleStore) validateControlIteratorValue(iter *pebble.Iterator) error {
	value, err := iter.ValueAndErr()
	if err != nil {
		return errors.WithStack(err)
	}
	_, err = s.decodeRaftControlValue(iter.Key(), value)
	return err
}

func (s *mvccStore) HasRaftControlMetadataPrefix(ctx context.Context, prefix []byte) (bool, error) {
	if scope := s.memoryEntryScope(ctx); scope != nil {
		if scope.failed != nil {
			return false, scope.failed
		}
		found, err := scope.staged.HasRaftControlMetadataPrefix(ctx, prefix)
		if err != nil {
			return false, scope.fail(err)
		}
		return found, nil
	}
	if _, err := raftControlKey(prefix); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, errors.WithStack(err)
	}
	return s.hasVisibleControlPrefix(string(prefix)), nil
}

func (s *mvccStore) hasVisibleControlPrefix(prefix string) bool {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	for key, change := range s.controlOverlay {
		if !change.removed && strings.HasPrefix(key, prefix) {
			return true
		}
	}
	for key := range s.raftControl {
		if strings.HasPrefix(key, prefix) && !s.controlOverlay[key].removed {
			return true
		}
	}
	return false
}
