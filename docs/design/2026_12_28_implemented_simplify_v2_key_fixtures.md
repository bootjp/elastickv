# Simplify v2 key fixtures in Pebble tests

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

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

All 23 selected tests passed under the race detector. Forward and reverse
scans with visible and physical limits retained the same four benchmark
names as the base. A temporary overlay that omitted the last promotion
write passed the old test and failed the new final-target read.
