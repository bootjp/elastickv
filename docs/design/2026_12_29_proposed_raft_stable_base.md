# Constant-time access to the stable Raft entry range

Status: Proposed
Author: bootjp
Date: 2026-12-29

## Problem

Ready accounting borrows the complete stable slice to distinguish shared arrays
and entries from owned memory. MemoryStorage.Entries calls limitSize even when
the caller passes Raft's noLimit sentinel. That counts protobuf bytes for every
retained entry under the storage mutex, including on read-heavy turns.

## Decision

Skip size limiting in the embedded MemoryStorage only for noLimit. Preserve the
lock, bounds checks, errors, call statistics and capacity clipping. Keep finite
limits on the current path, including the first-entry exception. Return the
original backing array and pointers. Copying the range would both cost linear
time and invalidate the memory accounting proof. Do not change Ready ownership,
Raft admission, WAL validation or persistence. No configuration or migration
is required. Reverting the optimization restores the former performance.

## Validation

Verify slice and element identity through compaction, finite limits, append
isolation and empty storage. Benchmark pipelineStableBase on identical histories
before and after this change with allocations reported. Run race tests and
record separate results for the embedded module and application.
