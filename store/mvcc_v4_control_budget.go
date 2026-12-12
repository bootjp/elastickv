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
type v4ControlBudget struct{ records, remainingBytes int64 }

const v4ControlFieldPairBytes = 16 // two uint64 fields

func newV4ControlBudget() v4ControlBudget {
	return v4ControlBudget{maxSnapshotVersionCount, int64(max(0, maxSnapshotValueSize)) - v4ControlFieldPairBytes}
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

// Refresh the shared allowance at stream creation and seal. Appends debit it
// in the same indexed entry as the records, using a single point read. Generic
// control writers do not participate in this ledger, so the seal refresh also
// accounts for unrelated writes made since stream creation.
func v4AdmissionBudget(ctx context.Context, st RaftControlMetadataStore, refresh bool) (v4ControlBudget, error) {
	budget := newV4ControlBudget()
	key := []byte(v4ControlBudgetKey)
	if !refresh {
		err := budget.read(ctx, st, key)
		return budget, err
	}
	budget.add(len(key), v4ControlBudgetBytes)
	var err error
	switch owner := st.(type) {
	case *mvccStore:
		err = budget.checkMemory(ctx, owner.memoryEntryScope(ctx).staged, key)
	case *pebbleStore:
		err = budget.checkPebble(ctx, owner, key)
	default:
		err = ErrRaftControlScopeRequired
	}
	return budget, err
}

func (b *v4ControlBudget) read(ctx context.Context, st RaftControlMetadataStore, key []byte) error {
	raw, err := readV4Metadata(ctx, st, key)
	if err != nil {
		return err
	}
	if len(raw) != v4ControlBudgetBytes {
		return ErrInvalidExportBudget
	}
	records := binary.BigEndian.Uint64(raw)
	usedBytes := binary.BigEndian.Uint64(raw[v4SequenceBytes:])
	if records > maxSnapshotVersionCount || usedBytes > math.MaxInt64 {
		return ErrInvalidExportBudget
	}
	if int64(usedBytes) > b.remainingBytes {
		return ErrInvalidExportBudget
	}
	b.records -= int64(records)
	b.remainingBytes -= int64(usedBytes)
	return b.err()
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
	raw := binary.BigEndian.AppendUint64(nil, uint64(records))
	raw = binary.BigEndian.AppendUint64(raw, uint64(usedBytes))
	return stageV4Metadata(ctx, st, []byte(v4ControlBudgetKey), raw)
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
