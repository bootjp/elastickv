package store

import (
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// HasMigrationRecords checks retained job metadata before fixing a group's
// ownership. It is called only during replicated CAS activation.
func HasMigrationRecords(st MVCCStore) (bool, error) {
	switch s := st.(type) {
	case *mvccStore:
		s.mtx.RLock()
		defer s.mtx.RUnlock()
		return len(s.migrationAcks)+len(s.migrationHLCFloors)+len(s.migrationPromotions)+len(s.migrationRetired) != 0, nil
	case *pebbleStore:
		return s.hasMigrationRecords()
	default:
		return false, ErrNotSupported
	}
}

func (s *pebbleStore) hasMigrationRecords() (bool, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return false, err
	}
	acks, err := s.readMigrationImportAcks()
	if err != nil || len(acks) != 0 {
		return len(acks) != 0, err
	}
	floors, err := s.readMigrationHLCFloors()
	if err != nil || len(floors) != 0 {
		return len(floors) != 0, err
	}
	promotions, err := s.readPebblePromotionStates()
	if err != nil || len(promotions) != 0 {
		return len(promotions) != 0, err
	}
	retired, err := s.readMigrationRetiredJobs()
	return len(retired) != 0, err
}

// StageRaftEntryProgress checks for replay and stages the current entry's
// index even when all of its requests are rejected. Call it before applying
// any requests in the scope. An error from the entry callback discards it.
func StageRaftEntryProgress(ctx context.Context, index uint64) (replayed bool, err error) {
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc != nil {
		return sc.stageProgress(index)
	}
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc != nil {
		return sc.stageProgress(index)
	}
	return false, errors.Wrap(ErrNotSupported, "Raft entry progress requires a data scope")
}

func (sc *raftEntryScope) stageProgress(index uint64) (bool, error) {
	if err := sc.checkDataIndex(index); err != nil {
		return false, err
	}
	if index == 0 {
		return false, nil
	}
	s := sc.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != sc.db {
		return false, sc.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	persisted, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return false, sc.fail(err)
	}
	if present && index <= persisted {
		return true, nil
	}
	sc.touched = true
	return false, nil
}

func (sc *memoryRaftEntry) stageProgress(index uint64) (bool, error) {
	if err := sc.allowData(); err != nil {
		return false, err
	}
	if index != sc.index {
		return false, sc.fail(errors.WithStack(ErrRaftEntryIndexMismatch))
	}
	if index == 0 {
		return false, nil
	}
	if index <= sc.staged.controlAppliedIndex {
		return true, nil
	}
	sc.staged.controlAppliedIndex = index
	return false, nil
}

// RaftEntryCommitWatermark returns the advertised commit timestamp including
// writes staged earlier in this entry.
func RaftEntryCommitWatermark(ctx context.Context) (uint64, error) {
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc != nil {
		return max(sc.store.LastCommitTS(), sc.maxAdvertisedCommitTS), nil
	}
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc != nil {
		return sc.staged.LastCommitTS(), nil
	}
	return 0, errors.Wrap(ErrNotSupported, "Raft entry watermark requires a data scope")
}

// RaftEntryLatestRecord reads the version and authenticated visibility
// metadata of the head in the entry view, including tombstones and expired
// records, without returning the previous value. The caller evaluates
// liveness at the replicated write timestamp.
func RaftEntryLatestRecord(ctx context.Context, key []byte) (VersionedValue, error) {
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc != nil {
		if r, ok := sc.store.boundGeneration(ctx); ok {
			head, err := r.HeadAt(key, math.MaxUint64)
			head.Value = nil
			return head, err
		}
		return sc.latestRecord(key)
	}
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc != nil {
		version, exists := sc.staged.latestVersionLocked(key)
		if !exists {
			return VersionedValue{}, ErrKeyNotFound
		}
		version.Value = nil
		return version, nil
	}
	return VersionedValue{}, errors.Wrap(ErrNotSupported, "Raft entry head read requires a data scope")
}

func (sc *raftEntryScope) latestRecord(key []byte) (VersionedValue, error) {
	s := sc.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != sc.db {
		return VersionedValue{}, errors.WithStack(ErrRaftEntryStoreSwapped)
	}
	iter, err := sc.batch.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(key),
		UpperBound: s.keys.versionEnd(key),
	})
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	record, err := s.readRaftEntryHead(iter, key)
	if closeErr := iter.Close(); closeErr != nil {
		return VersionedValue{}, errors.Wrap(closeErr, "close Raft entry head iterator")
	}
	return record, err
}

func (s *pebbleStore) readRaftEntryHead(iter *pebble.Iterator, key []byte) (VersionedValue, error) {
	if !s.seekVisibleVersion(iter, key, s.keys.versionStart(key)) || !s.skipMetadataForward(iter) {
		if err := iter.Error(); err != nil {
			return VersionedValue{}, errors.WithStack(err)
		}
		return VersionedValue{}, ErrKeyNotFound
	}
	k := iter.Key()
	ts, exact := s.keys.exactVersion(k, key)
	if !exact {
		return VersionedValue{}, ErrKeyNotFound
	}
	raw, err := iter.ValueAndErr()
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	value, err := decodeValueView(raw)
	if err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	if _, _, err := s.decryptAuthenticatedForKey(k, value, value.Value); err != nil {
		return VersionedValue{}, err
	}
	return VersionedValue{TS: ts, Tombstone: value.Tombstone, ExpireAt: value.ExpireAt}, nil
}
