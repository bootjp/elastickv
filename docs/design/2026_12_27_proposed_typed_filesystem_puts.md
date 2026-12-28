# Type filesystem write pairs

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Pass each filesystem metadata write to putElems as a pair with a byte slice key and one JSON value. Use a two-argument constructor so every call must supply both. Keep heterogeneous values at the JSON encoding boundary. Remove the alternating argument count check and dynamic key assertion. Preserve key copying, write order, encoding errors, transaction boundaries and on-disk formats.

## Verification and rollback

Test ordered mixed values, key ownership, empty input and failure without partial output. Run filesystem race tests, lint and Jepsen Stress. Revert this change as a unit to restore alternating arguments.
