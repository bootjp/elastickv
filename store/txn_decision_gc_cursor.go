package store

import (
	"bytes"
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Both legacy physical cursor encodings sort below this tag, so the first
// logical page can advance via the existing Raft compare-and-swap and byte
// ordering checks. After the tag comes an inclusive logical key bound.
const txnDecisionLogicalCursorTag = 0xff
const txnDecisionGCMaxKeyBytes = MaxTxnDecisionGCBytes / 2

func txnDecisionSweepBounds(cursor []byte) (lower, prefix []byte, err error) {
	commit, rollback := []byte(txnDecisionCommitPrefix), []byte(txnDecisionRollbackPrefix)
	if len(cursor) == 0 {
		return commit, commit, nil
	}
	if cursor[0] == txnDecisionLogicalCursorTag {
		lower := cursor[1:]
		switch {
		case bytes.HasPrefix(lower, commit):
			return lower, commit, nil
		case bytes.HasPrefix(lower, rollback):
			return lower, rollback, nil
		default:
			return nil, nil, errors.New("invalid transaction decision GC logical cursor")
		}
	}
	// Physical order can differ even for two keys in the same prefix.
	// Rescan the current prefix; an already completed commit prefix stays
	// complete. Retirement tombstones make this rescan idempotent.
	v2Rollback := pebbleMemComparableKeys.prefixStart(rollback)
	if bytes.HasPrefix(cursor, rollback) || bytes.Equal(cursor, keyUpperBound(rollback)) ||
		bytes.HasPrefix(cursor, v2Rollback) || bytes.Equal(cursor, keyUpperBound(v2Rollback)) {
		return rollback, rollback, nil
	}
	return commit, commit, nil
}

func (s *pebbleStore) planLogicalTxnDecisionSweep(ctx context.Context, cursor []byte, floor uint64) (page TxnDecisionGCPage, err error) {
	lower, prefix, err := txnDecisionSweepBounds(cursor)
	if err != nil {
		return page, err
	}
	physicalPrefix := s.keys.prefixStart(prefix)
	scan, err := s.db.NewIter(&pebble.IterOptions{LowerBound: physicalPrefix, UpperBound: keyUpperBound(physicalPrefix)})
	if err != nil {
		return page, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, scan.Close()) }()
	lookup, err := scan.Clone(pebble.CloneOptions{})
	if err != nil {
		return page, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, lookup.Close()) }()

	page, err = s.scanLogicalTxnDecisionSweep(ctx, scan, lookup, lower, floor)
	if err == nil && len(page.Cursor) == 0 && bytes.Equal(prefix, []byte(txnDecisionCommitPrefix)) {
		page.Cursor = append([]byte{txnDecisionLogicalCursorTag}, txnDecisionRollbackPrefix...)
	}
	return page, err
}

func (s *pebbleStore) scanLogicalTxnDecisionSweep(ctx context.Context, scan, lookup *pebble.Iterator, lower []byte, floor uint64) (page TxnDecisionGCPage, err error) {
	budget := txnDecisionGCCandidateBytes
	for scanned := 0; ; scanned++ {
		key, err := s.nextHistoryKeyWithPrefixLimit(ctx, scan, lookup, lower, txnDecisionGCMaxKeyBytes+1)
		if err != nil {
			return page, err
		}
		if key == nil {
			return page, errors.Join(ctx.Err(), scan.Error(), lookup.Error())
		}
		if scanned == redisFenceGCScanLimit || len(page.Candidates) == MaxTxnDecisionGCKeys {
			page.Cursor = append([]byte{txnDecisionLogicalCursorTag}, lower...)
			return page, nil
		}
		if len(key) > txnDecisionGCMaxKeyBytes {
			// No key under this prefix can fit in a sweep command.
			lower = keyUpperBound(key[:txnDecisionGCMaxKeyBytes+1])
			continue
		}
		candidate, err := s.latestTxnDecisionSweepCandidate(lookup, key, floor)
		if err != nil {
			return page, err
		}
		lower = key
		lower = append(lower, 0)
		if len(candidate.Key) == 0 {
			continue
		}
		if len(candidate.Key) > budget {
			page.Cursor = append([]byte{txnDecisionLogicalCursorTag}, key...)
			return page, nil
		}
		budget -= len(candidate.Key)
		page.Candidates = append(page.Candidates, candidate)
	}
}

// Apply only replaces the latest exact version. Older versions would have
// no effect and may differ with replica-local reclamation.
func (s *pebbleStore) latestTxnDecisionSweepCandidate(lookup *pebble.Iterator, key []byte, floor uint64) (InternalRecordTombstone, error) {
	if !s.seekLogicalVersion(lookup, key, math.MaxUint64) {
		return InternalRecordTombstone{}, errors.WithStack(lookup.Error())
	}
	return s.txnDecisionCandidate(lookup, floor, false)
}
