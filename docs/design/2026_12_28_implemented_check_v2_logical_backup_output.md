# Check v2 keys through logical backup and offline audit

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

`TestV2PrefixKeysFlowThroughLogicalBackup` enables the Redis adapter but
supplies only unrecognised keys with indistinguishable values. It checks
neither the files nor the report. Losing every record can still pass.
In the same reader, the Raft control prefix already classifies the
rebased logical rules marker. A second key comparison is redundant.

## Scope

- Share the checksummed v2 fixture writer within the reader tests. Keep
  the existing raw and FSM framing cases, embedded zero, and checksum
  failure coverage.
- Feed the decoder real Redis string keys where one is a prefix of its
  neighbour and has two different versions. Assert the newest bytes for
  each file, exact counts and the audit's classification of real internal
  history. Preserve v2 physical order.
- Rely on the operational key classifier in the tag-zero branch. Preserve
  [the rebased marker contract](2026_12_11_proposed_memcomparable_mvcc_keys.md)
  in `emitRawEntry`. Accept the canonical marker without emitting it.
  Reject a malformed marker and a different protected control row, even
  with a valid checksum.
- Leave persisted data, the store, routing, the v1 reader and the logical
  decoder policy unchanged.

## Validation

Run the backup tests with the race detector and lint. Use uncommitted
overlays to check that dropping rows, losing audit counts or skipping
marker validation fails the relevant assertion.

## Result

The v2 metadata branch now delegates key recognition to the existing
classifier. The logical reader still checks the marker's canonical bytes.
Shared test framing covers checksummed streams for Redis prefix keys,
rollback history, and accepted and rejected control records.

The race-enabled backup package passed 590 top-level tests on macOS.
The Windows device-name case was skipped. The three focused tests passed
six consecutive race-enabled runs, and package lint reported no issues.
Temporary overlays dropped decoded rows, discarded audit counts or accepted
an invalid marker. The earlier tests passed each fault. The replacement
tests failed at the intended assertions.

## Additional regression coverage

A tag-zero name that resembles a user version must fail before the
callback. A rebased marker must have a live, non-expiring header even
when its body is correct. The rollback audit checks that the latest
row contributes one record and 24 logical bytes to
`transaction_retirement_unproven`, leaving the unknown-format count
and bytes at zero. The older row has a different, unrecognized body.
The marker key and its canonical value are tested on both sides of
their exact lengths. The reader must also reject a same-length
case variant, the encryption flag and a reserved flag bit. The former
marker spelling is a possible user key but cannot be tag-zero metadata.
A version-shaped name under `!txn|meta|` with a misspelled control
prefix or missing delimiter must also fail before the first callback.
