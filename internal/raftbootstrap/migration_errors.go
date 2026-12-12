package raftbootstrap

import "github.com/cockroachdb/errors"

// Replication admission and MVCC apply report the same migration failures.
var (
	ErrMigrationOwnership      = errors.New("migration ownership evidence mismatch; retry attestation")
	ErrMigrationCleanupCutover = errors.Wrap(ErrMigrationOwnership, "cleanup requires durable cutover or abandonment")
)
