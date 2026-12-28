# Simplify v2 key fixtures in Pebble tests

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

Several tests still describe parity between two Pebble encodings. Their
format tables now contain only the v2 comparer. The public scan benchmark
also maintains a separate copy of the shared store initializer, including
a branch for the retired encoding.

## Scope

- Eliminate single-format wrappers in the physical scan, exact promotion,
  history cleanup, local blob, history bound and Redis fence tests. Name
  the cases after the behavior they check. Preserve meaningful subcases,
  staged writes, prefix boundaries, NUL-heavy keys and pagination checks.
- Use the existing testing.TB helper for the scan benchmark. Keep the v2
  benchmark path, the four scan workloads, their data and timed loops.
  Initialize the v2 fixture without a dead format branch.
- Explain the adjacent point in the current physical encoding and check
  that promotion actually publishes the final prefix extension.
- Leave production key handling, compatibility checks, replay and the
  separate V4 measurement test unchanged.

## Verification

Run the affected tests under the race detector. Check both scan directions
with visible and physical limits and compare benchmark names with the base.
Confirm that dropping the last promoted target is visible to the test.
