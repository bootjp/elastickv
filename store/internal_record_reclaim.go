package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	internalRecordReclaimScanLimit = 4096
	internalRecordReclaimByteLimit = 4 << 20
)

// InternalRecordTombstone identifies the exact version that retired an
// internal record. The caller must have fenced every consumer of the
// record, including stale writers, backups and migration readers, before
// requesting physical reclamation.
type InternalRecordTombstone struct {
	Key      []byte
	CommitTS uint64
}

type internalRecordTombstoneKind uint8

const (
	internalRecordGeneric internalRecordTombstoneKind = iota
	internalRecordRedisFence
	internalRecordTxnDecision
)

var errInternalRecordReclaimBudget = errors.New("store: internal record reclamation budget exceeded")

type InternalRecordReclaimResult uint8

const (
	InternalRecordReclaimUnchanged InternalRecordReclaimResult = iota
	InternalRecordReclaimed
	InternalRecordReclaimBudgetExceeded
)

// ReclaimInternalRecord removes a retired key's entire retained history in
// one synced Pebble batch. It is local physical maintenance following a
// replicated logical retirement. Its outcome must not drive FSM decisions:
// the amount of history still on disk may differ across replicas.
func (s *pebbleStore) ReclaimInternalRecord(ctx context.Context, expected InternalRecordTombstone) (InternalRecordReclaimResult, error) {
	if !reclaimableInternalRecordKey(expected.Key) || expected.CommitTS == 0 {
		return InternalRecordReclaimUnchanged, errors.New("store: invalid internal record reclamation target")
	}
	if s.raftEntryScopeFrom(ctx) != nil {
		return InternalRecordReclaimUnchanged, errors.New("store: internal record reclamation cannot run inside a Raft entry")
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return InternalRecordReclaimUnchanged, err
	}
	defer s.dbMu.RUnlock()
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return InternalRecordReclaimUnchanged, err
	}

	_, retainedTS := s.compactionWatermarks()
	if expected.CommitTS > retainedTS {
		return InternalRecordReclaimUnchanged, nil
	}
	return s.reclaimInternalRecordLocked(ctx, expected)
}

func (s *pebbleStore) reclaimInternalRecordLocked(ctx context.Context, expected InternalRecordTombstone) (result InternalRecordReclaimResult, err error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(expected.Key),
		UpperBound: s.keys.versionEnd(expected.Key),
	})
	if err != nil {
		return InternalRecordReclaimUnchanged, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	batch := s.db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	if err := s.stageRetiredInternalRecordDeletes(ctx, expected, iter, batch, internalRecordGeneric); err != nil {
		if errors.Is(err, errInternalRecordReclaimBudget) {
			return InternalRecordReclaimBudgetExceeded, nil
		}
		return InternalRecordReclaimUnchanged, err
	}
	if batch.Empty() {
		return InternalRecordReclaimUnchanged, nil
	}
	if err := ctx.Err(); err != nil {
		return InternalRecordReclaimUnchanged, errors.WithStack(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return InternalRecordReclaimUnchanged, errors.WithStack(err)
	}
	return InternalRecordReclaimed, nil
}

func (s *pebbleStore) stageRetiredInternalRecordDeletes(
	ctx context.Context, expected InternalRecordTombstone, iter *pebble.Iterator, batch *pebble.Batch, kind internalRecordTombstoneKind,
) error {
	remaining := internalRecordReclaimScanLimit
	iter.First()
	version, found, err := s.keys.seekInternalRecordVersion(ctx, iter, expected.Key)
	if err != nil || !found {
		return err
	}
	retired, err := s.matchesInternalRecordTombstone(iter, version, expected.CommitTS, kind)
	if err != nil || !retired {
		return err
	}
	for found {
		if remaining == 0 {
			return errors.WithStack(errInternalRecordReclaimBudget)
		}
		remaining--
		if err := batch.Delete(iter.Key(), nil); err != nil {
			return errors.WithStack(err)
		}
		if batch.Len() > internalRecordReclaimByteLimit {
			return errors.WithStack(errInternalRecordReclaimBudget)
		}
		iter.Next()
		_, found, err = s.keys.seekInternalRecordVersion(ctx, iter, expected.Key)
		if err != nil {
			return err
		}
	}
	return nil
}

// seekInternalRecordVersion leaves iter positioned at the next exact match.
// A user's versions may be interleaved with other keys sharing its prefix.
func (f pebbleKeyFormat) seekInternalRecordVersion(ctx context.Context, iter *pebble.Iterator, key []byte) (uint64, bool, error) {
	var seek []byte
	for iter.Valid() {
		if err := ctx.Err(); err != nil {
			return 0, false, errors.WithStack(err)
		}
		rawKey := iter.Key()
		if f == pebbleMemComparableKeys {
			ts, found := f.exactVersion(rawKey, key)
			return ts, found, nil
		}
		suffix := rawKey[len(key):]
		if len(suffix) == timestampSize {
			if !isPebbleOperationalKey(rawKey) {
				return ^binary.BigEndian.Uint64(suffix), true, nil
			}
			iter.Next()
			continue
		}
		var next uint64
		if len(suffix) < timestampSize {
			var padded [timestampSize]byte
			copy(padded[:], suffix)
			next = binary.BigEndian.Uint64(padded[:])
		} else {
			next = binary.BigEndian.Uint64(suffix[:timestampSize])
			if next == math.MaxUint64 {
				return 0, false, nil
			}
			next++
		}
		// Jump over descendants of an encoded version. The next possible
		// exact key has the next eight-byte suffix in byte order.
		seek = appendEncodedKey(seek, key, ^next)
		iter.SeekGE(seek)
	}
	return 0, false, errors.WithStack(iter.Error())
}

// LatestExactCommitTS returns the newest physical MVCC version of key,
// including tombstones and expired values. It ignores prefix-sharing keys.
func (s *pebbleStore) LatestExactCommitTS(ctx context.Context, key []byte) (ts uint64, found bool, err error) {
	if err := s.lockOpenDB(); err != nil {
		return 0, false, err
	}
	defer s.dbMu.RUnlock()
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(key), UpperBound: s.keys.versionEnd(key),
	})
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	iter.First()
	return s.keys.seekInternalRecordVersion(ctx, iter, key)
}

func (s *pebbleStore) matchesInternalRecordTombstone(iter *pebble.Iterator, version, expectedTS uint64, kind internalRecordTombstoneKind) (bool, error) {
	if version != expectedTS {
		return false, nil
	}
	rawValue, err := iter.ValueAndErr()
	if err != nil {
		return false, errors.WithStack(err)
	}
	value, err := decodeValueView(rawValue)
	if err != nil {
		return false, err
	}
	switch kind {
	case internalRecordRedisFence:
		return s.redisFenceValueMatches(iter.Key(), value, true)
	case internalRecordTxnDecision:
		return s.matchesTxnDecisionRecord(iter, version, true)
	case internalRecordGeneric:
		if err := s.authenticateForKey(iter.Key(), value, value.Value); err != nil {
			return false, err
		}
		return value.Tombstone, nil
	default:
		return false, nil
	}
}

func reclaimableInternalRecordKey(key []byte) bool {
	for _, prefix := range [...]string{
		"!txn|lock|", "!txn|int|", txnDecisionCommitPrefix, txnDecisionRollbackPrefix,
		"!redis|txn-wide-hash|", "!redis|txn-wide-set|", "!redis|txn-wide-list|", "!redis|txn-wide-zset|",
	} {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return true
		}
	}
	return false
}

type internalRecordHistoryStatus uint8

const (
	internalRecordHistoryComplete internalRecordHistoryStatus = iota
	internalRecordHistoryOversized
	internalRecordHistoryDeferred
)

func (s *pebbleStore) addRetiredInternalRecordHistoryDeletes(ctx context.Context, batch *pebble.Batch, expected InternalRecordTombstone, kind internalRecordTombstoneKind) (status internalRecordHistoryStatus, err error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(expected.Key), UpperBound: s.keys.versionEnd(expected.Key),
	})
	if err != nil {
		return internalRecordHistoryComplete, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, errors.WithStack(iter.Close())) }()
	keyBatch := s.db.NewBatch()
	defer func() { err = errors.Join(err, errors.WithStack(keyBatch.Close())) }()
	if err := s.stageRetiredInternalRecordDeletes(ctx, expected, iter, keyBatch, kind); err != nil {
		if errors.Is(err, errInternalRecordReclaimBudget) {
			return internalRecordHistoryOversized, nil
		}
		return internalRecordHistoryComplete, err
	}
	if keyBatch.Empty() {
		return internalRecordHistoryComplete, nil
	}
	if !batch.Empty() && batch.Len()+keyBatch.Len() > internalRecordReclaimByteLimit {
		return internalRecordHistoryDeferred, nil
	}
	return internalRecordHistoryComplete, errors.WithStack(batch.Apply(keyBatch, nil))
}
