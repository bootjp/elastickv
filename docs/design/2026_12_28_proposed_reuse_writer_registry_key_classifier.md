# Use one writer registry key classifier in the store

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

The store duplicates the registry prefix, suffix size and separator checks,
then decodes the key and discards both IDs. The decoder already delegates
all shape validation to `encryption.IsRegistryKey`. The offline migration,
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
