# Validate v2 snapshot rows in place

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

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

On restart, confirm the original value, write a newer version, reject both
old headers without losing that write and require v2 restore to roll it back.
After key rotation, prove that restoring a capture snapshot discards the later
capture and its row and restores the applied index. Retain the independent
fresh-target capture test without its single-format loop.

Run the focused store tests under the race detector. Both rollback checks
must fail when the final database swap is bypassed.
