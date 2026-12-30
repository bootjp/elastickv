# Check concurrent keystore snapshots

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

The concurrent keystore test discards every write error and read result.
It passes even if no write takes effect. Each new key also increases the
copy and sort costs throughout the test, as noted in the
[earlier test audit](2026_10_16_implemented_test_suite_cleanup.md).

## Scope

- Keep four writers and sixteen readers, each running 5,000 iterations.
  Give each writer a disjoint ID range. Insert a new ID on each iteration
  and delete the oldest one as the writer advances a bounded window.
- Check each write and read back the inserted entry before the same
  writer can delete it. The final window alone cannot detect a missing
  entry that would have been deleted.
- Keep one stable entry outside the writer ranges. Each reader checks
  the initial state, then the exact snapshot after one insert per writer.
  Release the remaining iterations for concurrent reads and writes.
  Check strictly increasing IDs and the stable entry during churn.
  Do not compare independent reads of keys being deleted.
- Join all workers and check that exactly the expected IDs remain.
  Failures must not log key material.
- Change only the concurrent test and its test helpers. Keep the
  production keystore and the other tests unchanged.

## Verification

Silently dropping just ID 2 or just ID 106 passed the earlier final-window
check in all three trials for each ID. The updated test caught each
omission before eviction. It also detected an incorrect value, a write
error, missing initial and intermediate snapshots, and a duplicate ID.
Each of the seven temporary overlays failed as expected in three trials
without a timeout. The race detector reported no issues in 30 clean runs
across three CPU settings or in the 320 encryption package tests.
