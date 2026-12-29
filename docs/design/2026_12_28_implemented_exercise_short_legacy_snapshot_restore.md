# Exercise short legacy snapshots at the FSM boundary

Status: Implemented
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

## Result

A seven-byte prefix now passes through the FSM to a recording store.
The real empty snapshot has a separate test with a pre-existing key.
The ordinary round trip checks the byte count and the restored value
through the public snapshot interface.

The original empty MVCC fixture measured 32 bytes. A temporary overlay
that dropped one buffered byte for seven-byte inputs never triggered
there. It failed the revised test at the store boundary. Bypassing
restore and reporting only the body length also passed the old tests
and failed the new ones. The length probe reported 81 for 97 emitted
bytes. The focused checks and the kv package passed with race
detection.

## Additional regression coverage

The seven-byte handoff now covers both forms of EOF specified in
Stage 8a. One reader returns the final bytes and ErrUnexpectedEOF
together. A store that declines the payload after consuming it must
also be able to return its rejection through the public Restore call.
This includes EOF and ErrUnexpectedEOF from the store itself.

The ordinary snapshot must include the V1 magic and all eight bytes
of the zero ceiling. Restore accepts a headerless store snapshot, so
the round trip checks this prefix before reading back the key. The
smaller image in the ceiling test also checks the emitted byte count.
Short-input cases vary the length and content and check a single
store call, including binary data distinct from the shared magic.
All prefix lengths from zero through seven reach the store. A read
failure other than EOF, before any data or after a partial prefix,
must instead reach the caller without a store call or clock change.
The reader fails only once, then returns EOF. Verify there is no retry
and that both the issued timestamp and the physical ceiling survive.
This also applies when the bytes already suggest a legacy MVCC or
binary payload. A caller that peeks before handing over its buffered
reader must deliver the same unread bytes to the store exactly once.
