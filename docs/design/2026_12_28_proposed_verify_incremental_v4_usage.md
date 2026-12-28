# Verify incremental V4 usage before admission

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

The measured-usage test calls admission before inspecting the cache. Admission
can repopulate an empty cache with a full scan, so the test still passes when
either the cross-entry handoff or the per-write update is disabled. A private
zero-credit wrapper in production is now called only by tests and a benchmark.

## Scope

- Prime the measurement once and check its database identity and counters
  before subsequent admissions. Compare warm admission and usage with a
  forced recount over the same staged view.
- Exercise insert, overwrite, delete, unrelated namespaces, an aborted entry
  and a subsequent entry. Verify that abort preserves the committed usage.
- Remove the single-format loop and call the credit-aware admission helper
  with explicit zero credit in tests and the benchmark. Keep job credits,
  limits, persisted metadata and the production update path unchanged.

## Verification

Run the V4 tests with the race detector and exercise both benchmark modes.
Independently disabling cache handoff or incremental updates in temporary
source overlays must fail the measured-usage test.
