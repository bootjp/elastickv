# Exercise short legacy snapshots at the FSM boundary

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

[Stage 8a §3.2](2026_05_29_implemented_8a_snapshot_header_v2.md)
requires a headerless stream shorter than eight bytes to reach the store
unchanged. TestFSMSnapshotRestoreSmallLegacy currently asks the MVCC
writer for an empty snapshot. The magic, version and checksum alone
occupy 16 bytes. The fixture never reaches the short-stream path. The
header parser has its own short-input checks, which stop before the FSM
passes the buffered reader to the store.

TestSnapshot checks the same error twice and discards the byte count
reported by WriteTo. A correct payload with an incorrect length can pass.

## Scope

- Pass a fixed seven-byte payload through the public FSM restore path.
  Capture what reaches the inner store and check the exact bytes and
  zero HLC ceiling. The short payload tests the handoff only. It is
  not an MVCC snapshot.
- Keep a separate restore of a real empty, headerless MVCC snapshot.
  Show that restoring it removes an existing key and returns the
  specific missing-key error. Keep the populated legacy round trip.
- In the ordinary round trip, use the snapshot interface, check the
  write count against the bytes emitted, and stop on failed prerequisites.
  Preserve the source and restored value checks.
- Confine changes to kv/snapshot_test.go. Leave the wire format, store,
  FSM and clock code unchanged.

## Validation

Inject loss of a buffered byte after parsing a short stream, bypass
the empty restore, and return an incorrect byte count while preserving
the output bytes. Compare the existing and updated tests on each fault
in temporary overlays. Run the relevant restore tests, the kv package
with race detection and lint.
