package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Verification runs on an opened database or a private restore candidate.
// The live indexed admission path only reads fixed-size budget records.
func (s *pebbleStore) verifyV4IsolatedCapacity() error {
	ctx := context.Background()
	expected, found, err := readV4IsolatedBudget(ctx, s)
	if err != nil {
		return err
	}
	if !found {
		for _, prefix := range []string{v4SourcePreparationPrefix, v4TargetPreparationPrefix} {
			if err := rejectV4OrphanCapacity(ctx, s, []byte(prefix)); err != nil {
				return err
			}
		}
		return nil
	}
	actual := newV4ControlBudget()
	actual.add(len(v4IsolatedBudgetKey), v4ControlBudgetBytes)
	for _, prefix := range measuredV4Ranges {
		if err := s.measureV4CapacityRange(prefix, &actual, false); err != nil {
			return err
		}
	}
	if err := s.measureV4CapacityRange(v4JobBudgetPrefix, &actual, true); err != nil {
		return err
	}
	if actual.records != expected.records || actual.remainingBytes != expected.remainingBytes {
		return errors.Wrap(ErrInvalidExportBudget, "isolated V4 usage disagrees with persisted capacity")
	}
	return nil
}

func (s *pebbleStore) measureV4CapacityRange(namespace string, budget *v4ControlBudget, reservations bool) (err error) {
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + namespace))
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	var job uint64
	var plan [32]byte
	for ok := it.First(); ok; ok = it.Next() {
		value, err := s.readCapacityMeasureValue(it)
		if err != nil {
			return err
		}
		tail := it.Key()[len(prefix):]
		budget.add(len(namespace)+len(tail), len(value))
		if reservations {
			if err := measureV4OutstandingCredit(tail, value, &job, &plan, budget); err != nil {
				return err
			}
		}
		if err := budget.err(); err != nil {
			return err
		}
	}
	return errors.WithStack(it.Error())
}

func (s *pebbleStore) readCapacityMeasureValue(it *pebble.Iterator) ([]byte, error) {
	value, err := it.ValueAndErr()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return s.decodeRaftControlValue(it.Key(), value)
}

func measureV4OutstandingCredit(key, value []byte, job *uint64, plan *[32]byte, budget *v4ControlBudget) error {
	if len(key) != 2*v4SequenceBytes || len(value) != v4JobBudgetSize {
		return ErrInvalidExportBudget
	}
	id := binary.BigEndian.Uint64(key)
	bracket := binary.BigEndian.Uint64(key[v4SequenceBytes:])
	if id == 0 || (bracket == 0) != (id != *job) {
		return ErrInvalidExportBudget
	}
	digest := value[:len(*plan)]
	if bracket == 0 {
		*job = id
		copy(plan[:], digest)
	}
	if *plan == ([32]byte{}) || !bytes.Equal(plan[:], digest) {
		return ErrInvalidExportBudget
	}
	return applyV4OutstandingBalance(bracket, value[len(*plan):], budget)
}

func applyV4OutstandingBalance(bracket uint64, value []byte, budget *v4ControlBudget) error {
	records := binary.BigEndian.Uint64(value)
	size := binary.BigEndian.Uint64(value[v4SequenceBytes:])
	pages := binary.BigEndian.Uint64(value[2*v4SequenceBytes:])
	if (bracket == 0) != (pages == 0) || records > math.MaxInt64 || size > math.MaxInt64 {
		return ErrInvalidExportBudget
	}
	budget.records -= int64(records)
	budget.remainingBytes -= int64(size)
	return budget.err()
}
