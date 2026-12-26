# Retire Pebble test paths left after the v2 cutover

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Scope

After #1698 the server uses v2 physical keys. The old append helpers are reached by their own tests and the opt-in comparison benchmark. The compaction cursor and snapshot timestamp wrappers each have a single test caller. Preserve the legacy snapshot rejection, logical key encoding, and benchmark comparison.

## Changes

- Keep the legacy benchmark's scratch buffer and descending timestamp suffix under the existing prototype build tag. Use the common prefix successor algorithm for its non-legacy scan.
- Exercise the v2 point encoder and version end bound with reused storage, escaped zero bytes, and trailing 0xff bytes. Check buffer identity and the exact key interval.
- Use the store's configured cursor reader and snapshot creation path in tests. Remove the single-source, single-target restore matrix and check the restored marker, versions, and deletion directly.

## Verification

Compare executable and test reachability, check the prototype build tag, run store race tests and lint, and verify CI. No public API, storage format, replay rules or migration protocols change. Revert the implementation commit to restore the prior tests.
