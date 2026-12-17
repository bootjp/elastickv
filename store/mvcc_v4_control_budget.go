package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"weak"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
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

// A measured ledger cannot account for unrelated writes between pages.
func v4AdmissionBudget(ctx context.Context, st RaftControlMetadataStore, allowMissing bool) (v4ControlBudget, error) {
	return v4AdmissionBudgetWithCredit(ctx, st, allowMissing, 0)
}

func v4AdmissionBudgetWithCredit(ctx context.Context, st RaftControlMetadataStore, allowMissing bool, measuredCredit int64) (v4ControlBudget, error) {
	budget := newV4ControlBudget()
	key := []byte(v4ControlBudgetKey)
	raw, err := readV4Metadata(ctx, st, key)
	if err == nil {
		// A local refresh could reclaim space reserved on another member.
		// All stream writers debit a certified ledger until the next attestation.
		reuse, err := budget.loadLedger(raw, true)
		if err != nil || reuse {
			return budget, err
		}
	} else if !allowMissing || !errors.Is(err, ErrKeyNotFound) {
		return budget, err
	}
	// An isolated section cannot be initialized by a page or header.
	if dedicated, err := dedicatedV4ControlEnabled(ctx, st); err != nil || dedicated {
		return budget, errors.Join(ErrInvalidExportBudget, err)
	}
	// Measure the old records with room for the pending replacement. Return
	// the unadjusted balance so the writer credits only a verified reservation.
	measuredCredit = min(measuredCredit, math.MaxInt64-max(0, budget.remainingBytes))
	budget.remainingBytes += measuredCredit
	budget.add(len(key), v4ControlBudgetBytes)
	// Each replica may have its own signed probe, or none. Reserve the
	// largest permitted record even before offline preparation.
	budget.add(v4PreparedKeyBytes, raftbootstrap.MaxFileSize)
	if err := budget.recount(ctx, st, key); err != nil {
		return budget, err
	}
	if err := budget.err(); err != nil {
		return budget, err
	}
	budget.remainingBytes -= measuredCredit
	return budget, nil
}

func (b *v4ControlBudget) recount(ctx context.Context, st RaftControlMetadataStore, key []byte) error {
	switch owner := st.(type) {
	case *mvccStore:
		return b.checkMemory(ctx, owner.memoryEntryScope(ctx).staged, key)
	case *pebbleStore:
		return b.checkPebble(ctx, owner, key)
	default:
		return ErrRaftControlScopeRequired
	}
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

const v4PreparedKeyBytes = len(baselinePreparedRawPrefix) - len(RaftControlMetadataPrefix) + len(raftbootstrap.UUID{}) + timestampSize
const v4PreparedReservation = v4ControlFieldPairBytes + v4PreparedKeyBytes + raftbootstrap.MaxFileSize

func (b *v4ControlBudget) countMeasured(key []byte, size int, prepared *bool) error {
	if len(key) == v4PreparedKeyBytes && bytes.HasPrefix(key, []byte(baselinePreparedRawPrefix[len(RaftControlMetadataPrefix):])) {
		if *prepared || size > raftbootstrap.MaxFileSize {
			return ErrInvalidExportBudget
		}
		*prepared = true
		return nil
	}
	b.add(len(key), size)
	return b.err()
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
	return b.countPebbleControls(ctx, sc, iter, prefix, replacement)
}

func (b *v4ControlBudget) countPebbleControls(ctx context.Context, sc *raftEntryScope, iter *pebble.Iterator, prefix, replacement []byte) error {
	var prepared bool
	usage := v4MeasuredUsage{db: weak.Make(sc.db)}
	reuse := sc.v4Measured.db == usage.db
	if reuse {
		b.records -= sc.v4Measured.records
		b.remainingBytes -= sc.v4Measured.size
	}
	for ok := iter.First(); ok; {
		if err := ctx.Err(); err != nil {
			return errors.Wrap(err, "count control records")
		}
		key := iter.Key()[len(prefix):]
		if bytes.Equal(key, replacement) {
			ok = iter.Next()
			continue
		}
		stream := measuredV4Range(key)
		if reuse && stream != "" {
			ok = iter.SeekGE(PrefixScanEnd(append(bytes.Clone(prefix), stream...)))
			continue
		}
		if err := b.measureControl(sc.store, iter, key, &usage, &prepared); err != nil {
			return err
		}
		ok = iter.Next()
	}
	return b.finishMeasurement(sc, iter, usage, reuse)
}

func (b *v4ControlBudget) measureControl(s *pebbleStore, iter *pebble.Iterator, key []byte, usage *v4MeasuredUsage, prepared *bool) error {
	raw, err := iter.ValueAndErr()
	if err != nil {
		return errors.Wrap(err, "read control record")
	}
	plain, err := s.decodeRaftControlValue(iter.Key(), raw)
	if err != nil {
		return err
	}
	if measuredV4Range(key) != "" {
		usage.add(len(key), len(plain))
	}
	return b.countMeasured(key, len(plain), prepared)
}

func (b *v4ControlBudget) finishMeasurement(sc *raftEntryScope, iter *pebble.Iterator, usage v4MeasuredUsage, reuse bool) error {
	if err := errors.Wrap(iter.Error(), "iterate control records"); err != nil {
		return err
	}
	if !reuse {
		sc.v4Measured = usage
	}
	return b.err()
}

func (b *v4ControlBudget) checkMemory(ctx context.Context, s *mvccStore, replacement []byte) error {
	var prepared bool
	for key, value := range s.raftControl {
		if _, overlaid := s.controlOverlay[key]; overlaid || key == string(replacement) {
			continue
		}
		if err := b.countMeasured([]byte(key), len(value), &prepared); err != nil {
			return err
		}
	}
	for key, change := range s.controlOverlay {
		if change.removed || key == string(replacement) {
			continue
		}
		if err := b.countMeasured([]byte(key), len(change.value), &prepared); err != nil {
			return err
		}
	}
	return errors.Wrap(ctx.Err(), "count memory control records")
}
