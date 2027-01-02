# Keep V4 entry scope checks typed

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Scope selection

V4 transfer operations require an active, indexed Raft entry. Metadata
operations can use either the in-memory store or Pebble. Generation
metadata reads remain available on both backends. Operations that write
generation rows or access a Pebble batch need a typed Pebble scope.

Replace the untyped scope result with two checks. A single lookup
returns a small value containing at most one active entry selected by
the store type. Its validity predicate accepts either backend. Its Pebble
field supplies a usable `*raftEntryScope` only for the owning Pebble store. Preserve the existing context ownership and
`activeV4Scope` checks. Closed, failed, zero-index and control-only entries
must not authorize work. Look up the scope at each operation so later
failures and closure are observed.

## Compatibility and verification

Keep error selection and check ordering at the existing call sites,
including optional use of a Pebble batch. No change to on-disk records,
migration ordering, GC or publication rules is intended. Test both backends,
cross-store contexts and inactive states. Run migration, generation and
entry tests with the race detector and the scheduled Jepsen stress suite.
