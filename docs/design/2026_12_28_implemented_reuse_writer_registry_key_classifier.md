# Use one writer registry key classifier in the store

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The store duplicates the registry prefix, suffix size and separator checks,
then decodes the key and discards both IDs. The decoder already delegates
all shape validation to `encryption.IsRegistryKey`. Cleartext v2 snapshot restore,
startup probe and baseline paths should agree with that classifier.
The store also has a private pass-through under `IsPebbleOperationalKey`.

## Scope

- Use the existing allocation-free predicate at all four store call sites.
  Remove the duplicated shape test, unused decoding and the metadata
  pass-through. Keep the exported API and the independent offline backup
  classifier.
- Share the persisted writer registry fixture in migration tests. Preserve
  the cases for empty user data, exact registry-shaped user keys and MVCC
  key collisions.
- Replace the isolated shape test with a closed-store startup probe. Check
  byte-exact rows, missing rows and rejected ordinary or malformed keys.
- Exercise native v2 restore with a correctly framed registry value and a
  truncated one. Require the malformed value error and preserve existing
  destination data on failure. Keep the
  [writer registration format](2026_04_29_partial_data_at_rest_encryption.md)
  and all encryption, timestamp and migration behavior unchanged.

## Validation

Run race-enabled tests for store, encryption, startup wiring and backup
classification. Check that the common predicate rejects non-registry
inputs with the same shape constraints. Lint all touched packages.

## Result

The store uses encryption.IsRegistryKey at all four call sites. The public
operational key classifier still delegates to the existing metadata checks.
The probe test now opens a closed database and checks present and absent
rows, an ordinary version, unrelated metadata, malformed prefixes and
separators, and both length boundaries. A native v2 round trip verifies
that a truncated registry value fails with ErrRegistryValueMalformed and
preserves the destination value, timestamp and registry state.

The focused race tests passed five times. Race-enabled tests for store,
encryption, encryptionwiring and backup passed (1,652 top-level tests and
three skips for a subprocess helper, a power-cut test and a Windows check).
Store lint reported zero issues.

## Additional regression coverage

The malformed restore runs with both an empty registry and a valid
row at the same key. Check that the later destination epoch and all
its encoded bytes survive the rejection. The offline decoder must
also reject a truncated value under a nonlocal registry key after
removing the storage tag. The restored user point has the same
logical name as the registry key. Its timestamp suffix must keep it
on the MVCC decoding path. For the version whose encoding is exactly
a registry key, a leading user-supplied zero must make it representable.
Direct writes and imports each read back that version, then restore
a native snapshot into a fresh store. The original key, timestamp and
value must still appear together in the exported versions.
The startup probe takes a logical registry key. Reject an empty input
and an already storage-tagged key before opening the database.
Repeat with empty and missing databases and verify no files were created in
either location, including the sibling restore lock.
