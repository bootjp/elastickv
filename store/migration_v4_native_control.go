package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var v4ControlRanges = []string{"migration-v4/", "migration-v4-index/", v4ParticipantPrefix, v4ControlBudgetKey}

func (s *pebbleStore) v4Bounds(name string) ([]byte, []byte) {
	start := s.keys.meta([]byte(RaftControlMetadataPrefix + name))
	if name == v4ControlBudgetKey {
		return start, append(bytes.Clone(start), 0)
	}
	return start, PrefixScanEnd(start)
}

// An older binary may have written an opaque key under a now reserved prefix.
// Only fresh activation needs the empty namespace; recovery expects populated rows.
func (s *pebbleStore) checkV4ActivationEmpty(ctx context.Context, db pebble.Reader) error {
	for _, name := range append([]string{v4DataPrefix}, v4ControlRanges...) {
		start, end := s.v4Bounds(name)
		it, err := db.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: start, UpperBound: end})
		if err != nil {
			return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
		}
		found := it.First()
		if err := errors.Join(it.Error(), it.Close()); err != nil || found {
			return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
		}
	}
	return nil
}

// A native image stores the two snapshot sections in the same DB. Read
// only the control namespaces, using the candidate's physical keys as AAD.
func (s *pebbleStore) verifyNativeV4Controls(db pebble.Reader) error {
	records := make(map[string][]byte)
	budget := newV4ControlBudget()
	for _, name := range v4ControlRanges {
		start, end := s.v4Bounds(name)
		if err := s.readNativeV4ControlRange(db, start, end, &budget, records); err != nil {
			return err
		}
	}
	return validateV4ControlSection(records)
}

func (s *pebbleStore) readNativeV4ControlRange(db pebble.Reader, start, end []byte, budget *v4ControlBudget, records map[string][]byte) (err error) {
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.First(); ok; ok = it.Next() {
		key := s.keys.rawMetadata(it.Key())[len(RaftControlMetadataPrefix):]
		if len(key) > maxSnapshotKeySize-len(RaftControlMetadataPrefix) {
			return ErrInvalidExportBudget
		}
		if !dedicatedV4ControlKey(string(key)) {
			continue
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return errors.WithStack(err)
		}
		value, err := s.decodeRaftControlValue(it.Key(), raw)
		if err != nil {
			return err
		}
		budget.add(len(key), len(value))
		if err := budget.err(); err != nil {
			return err
		}
		records[string(key)] = value
	}
	return errors.WithStack(it.Error())
}
