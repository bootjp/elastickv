# Bind lower-bound timestamp allocation to its source

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Bind lower-bound allocation

Keep `TimestampAllocator` narrow. Provide a shared KV binding for a
configured allocator that exposes `NextAfter` directly when supported.
For an ordinary allocator, call `Next` once and reject a value at or below
the minimum. A missing allocator stays absent.

Configure the internal adapter and each dynamic allocator slot with the
binding for that source. Keep the original allocator available for ordinary
timestamps and admission. Publish the slot atomically, so switching back
to an ordinary source cannot retain the old lower-bound method. One-shot
KV calls use the same binding after resolving the active source. Coordinator
forwarding and batch reservation are separate contracts.

## Invariants and verification

Retain caller labels, error identity, returned values on errors, the
adapter's overflow guard and its fallback only on a missing runtime source.
Do not introduce a new HLC or use wall time. Test replacement in both
directions, ordinary allocations around the minimum, cancellation and the
legacy fallback. Run race tests, an allocation benchmark and the scheduled
Jepsen stress suite.
