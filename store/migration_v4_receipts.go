package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const v4AttemptReceiptPrefix = "!txn|meta|attempt|"

var ErrUnmappedAttemptReceipt = errors.Wrap(ErrMigrationOwnership, "transaction attempt receipt requires verified primary mapping")

// A local preflight can veto a job, never authorize it. Even an older version
// behind a tombstone may be retained in a history hold. Do not filter by the
// child bounds: the physical suffix is a digest, not an ordered route key.
func (s *pebbleStore) CheckV4AttemptReceipts(ctx context.Context) (err error) {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	start := s.keys.prefixStart([]byte(v4AttemptReceiptPrefix))
	it, err := s.db.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: start, UpperBound: keyUpperBound(start)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	if it.First() {
		return errors.WithStack(ErrUnmappedAttemptReceipt)
	}
	return errors.Join(ctx.Err(), it.Error())
}
