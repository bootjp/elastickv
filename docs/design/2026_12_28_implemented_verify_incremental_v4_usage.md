# Verify incremental V4 usage before admission

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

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

All 24 selected store tests passed with the race detector. Both measured
admission benchmark modes ran once. Separate temporary overlays disabled the
cross-entry handoff and the per-write update. Each passed the previous test
and failed the strengthened test at the cache check before admission.
