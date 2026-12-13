package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Admission uses logical snapshot bytes, independent of encryption, compression
// and physical key format. Include the index/count and both field lengths.
type v4ControlBudget struct {
	records, remainingBytes int64
	certified               bool
}

const v4ControlFieldPairBytes = 16 // two uint64 fields

func newV4ControlBudget() v4ControlBudget {
	return v4ControlBudget{records: maxSnapshotVersionCount, remainingBytes: int64(max(0, maxSnapshotValueSize)) - v4ControlFieldPairBytes}
}

func (b *v4ControlBudget) add(key, value int) {
	if b.records < 0 || b.remainingBytes < 0 {
		return
	}
	b.records--
	remaining := b.remainingBytes - v4ControlFieldPairBytes
	if key < 0 || value < 0 || int64(key) > remaining || int64(value) > remaining-int64(key) {
		b.remainingBytes = -1
		return
	}
	b.remainingBytes = remaining - int64(key) - int64(value)
}

func (b v4ControlBudget) err() error {
	// Use one verdict regardless of iteration order when both limits are exceeded.
	if b.records < 0 || b.remainingBytes < 0 {
		return ErrInvalidExportBudget
	}
	return nil
}

const v4ControlBudgetKey = "migration-v4-budget"
const v4ControlBudgetBytes = 2 * v4SequenceBytes

// Counts are bounded by maxSnapshotVersionCount. The high bit distinguishes
// a replicated reservation from a legacy measured ledger of the same size.
const v4CertifiedBudget = uint64(1) << 63

// Legacy streams refresh at creation and seal to account for unrelated
// writes. All streams debit their ledger in the same entry as their records.
func v4AdmissionBudget(ctx context.Context, st RaftControlMetadataStore, refresh bool) (v4ControlBudget, error) {
	budget := newV4ControlBudget()
	key := []byte(v4ControlBudgetKey)
	raw, err := readV4Metadata(ctx, st, key)
	if err == nil {
		// A local refresh could reclaim space reserved on another member.
		// All stream writers debit a certified ledger until the next attestation.
		reuse, err := budget.loadLedger(raw, refresh)
		if err != nil || reuse {
			return budget, err
		}
	} else if !refresh || !errors.Is(err, ErrKeyNotFound) {
		return budget, err
	}
	budget.add(len(key), v4ControlBudgetBytes)
	switch owner := st.(type) {
	case *mvccStore:
		err = budget.checkMemory(ctx, owner.memoryEntryScope(ctx).staged, key)
	case *pebbleStore:
		err = budget.checkPebble(ctx, owner, key)
	default:
		err = ErrRaftControlScopeRequired
	}
	if err != nil {
		return budget, err
	}
	return budget, budget.err()
}

func (b *v4ControlBudget) loadLedger(raw []byte, refresh bool) (bool, error) {
	if len(raw) != v4ControlBudgetBytes {
		return false, ErrInvalidExportBudget
	}
	records := binary.BigEndian.Uint64(raw)
	b.certified = records&v4CertifiedBudget != 0
	if refresh && !b.certified {
		return false, nil
	}
	records &^= v4CertifiedBudget
	usedBytes := binary.BigEndian.Uint64(raw[v4SequenceBytes:])
	if records > maxSnapshotVersionCount || usedBytes > math.MaxInt64 {
		return false, ErrInvalidExportBudget
	}
	if int64(usedBytes) > b.remainingBytes {
		return false, ErrInvalidExportBudget
	}
	b.records -= int64(records)
	b.remainingBytes -= int64(usedBytes)
	return true, b.err()
}

func (b v4ControlBudget) stage(ctx context.Context, st RaftControlMetadataStore) error {
	if err := b.err(); err != nil {
		return err
	}
	base := newV4ControlBudget()
	records := base.records - b.records
	usedBytes := base.remainingBytes - b.remainingBytes
	if records < 0 || usedBytes < 0 {
		return ErrInvalidExportBudget
	}
	count := uint64(records)
	if b.certified {
		count |= v4CertifiedBudget
	}
	raw := binary.BigEndian.AppendUint64(nil, count)
	raw = binary.BigEndian.AppendUint64(raw, uint64(usedBytes))
	key := []byte(v4ControlBudgetKey)
	switch sc := v4IndexedScope(ctx, st).(type) {
	case *memoryRaftEntry:
		if sc.index < sc.staged.controlAppliedIndex {
			return sc.fail(errors.WithStack(ErrRaftControlStaleIndex))
		}
		sc.writeControlMetadata(key, raw, false)
		return nil
	case *raftEntryScope:
		physical, err := raftControlKey(key)
		if err != nil {
			return sc.fail(err)
		}
		return sc.writeControlMetadata(physical, raw, false)
	}
	return ErrRaftControlScopeRequired
}

func (b *v4ControlBudget) checkPebble(ctx context.Context, s *pebbleStore, replacement []byte) (err error) {
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	sc := s.raftEntryScopeFrom(ctx)
	if sc.db != s.db {
		return ErrRaftEntryStoreSwapped
	}
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix))
	iter, err := sc.batch.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.Wrap(err, "open control record iterator")
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := ctx.Err(); err != nil {
			return errors.Wrap(err, "count control records")
		}
		key := iter.Key()[len(prefix):]
		if bytes.Equal(key, replacement) {
			continue
		}
		raw, err := iter.ValueAndErr()
		if err != nil {
			return errors.Wrap(err, "read control record")
		}
		plain, err := s.decodeRaftControlValue(iter.Key(), raw)
		if err != nil {
			return err
		}
		b.add(len(key), len(plain))
		if err := b.err(); err != nil {
			return err
		}
	}
	return errors.Wrap(iter.Error(), "iterate control records")
}

func (b *v4ControlBudget) checkMemory(ctx context.Context, s *mvccStore, replacement []byte) error {
	for key, value := range s.raftControl {
		if _, overlaid := s.controlOverlay[key]; overlaid || key == string(replacement) {
			continue
		}
		b.add(len(key), len(value))
		if err := b.err(); err != nil {
			return err
		}
	}
	for key, change := range s.controlOverlay {
		if change.removed || key == string(replacement) {
			continue
		}
		b.add(len(key), len(change.value))
		if err := b.err(); err != nil {
			return err
		}
	}
	return errors.Wrap(ctx.Err(), "count memory control records")
}
