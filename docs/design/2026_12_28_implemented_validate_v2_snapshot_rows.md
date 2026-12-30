# Validate v2 snapshot rows in place

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

The v2 Pebble reader still exposes a row conversion interface. Both paths
return the input key and value unchanged on success. The activation check
also returns an activation that its only caller discards. The restart and
encrypted capture tests both pass when a temporary test overlay skips the
final database swap. They read data already present in the destination.

## Scope

- Replace the two row pass-throughs with one error-only validator. Preserve
  key ordering, the bounds on the normalized key, retention handling and
  validation before staging the physical key and the retention-adjusted value.
- Keep the existing checks for cleartext metadata and envelopes. Metadata-only
  reads still decode envelopes without authentication. Encrypted full restores
  still authenticate against the physical key.
- Return only the activation error and keep close errors visible. Leave the
  snapshot format, checksums, batch durability, swap, v1 rejection and offline
  migration tools unchanged.

## Verification

The restart test checks the persisted value, writes a newer version and
verifies that both rejected headers leave it visible. A successful restore
must roll back the value and commit timestamp. The encrypted test verifies
capture records, user rows and applied progress before restore, immediately
afterward and after reopen. The fresh-target case now runs directly.

The focused store tests passed under the race detector. Bypassing the final
database swap in a temporary overlay failed both rollback tests. One test
saw the newer value and the other saw applied index 12 instead of 11.
