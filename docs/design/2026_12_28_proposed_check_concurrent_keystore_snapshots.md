# Check concurrent keystore snapshots

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

The concurrent keystore test discards every write error and read result.
It passes even if no write takes effect. Each new key also increases the
copy and sort costs throughout the test, as noted in the
[earlier test audit](2026_10_16_implemented_test_suite_cleanup.md).

## Scope

- Keep four writers and sixteen readers, each running 5,000 iterations.
  Give each writer a disjoint ID range. Insert a new ID on each iteration
  and delete the oldest one as the writer advances a bounded window.
- Keep one stable entry outside those ranges. Check write errors, ordered
  snapshots without duplicates, and reads of the stable entry during
  churn. Do not compare independent reads of keys being deleted.
- Join all workers and check that exactly the expected IDs remain.
  Failures must not log key material.
- Change only the concurrent test and its test helpers. Keep the
  production keystore and the other tests unchanged.

## Verification

Use a temporary overlay to drop the writer insertions. The old test must
pass and the updated test must detect the missing IDs. Exercise the test
repeatedly with the race detector and run the whole encryption package.
