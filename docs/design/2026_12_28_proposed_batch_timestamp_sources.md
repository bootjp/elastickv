# Bind lower-bound batch allocation at construction

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Optional batch lower bound

Both the local batch refill path and the leader-routed allocator select
`NextBatchAfter` when the source supports it and a positive minimum applies.
Use one private binding function for the optional method. Bind each source
once during construction, after its configuration is complete. The routed
allocator keeps the resulting interface alongside its local source. Neither
constructor changes the public `TSOAllocator` contract.

## Ordering and errors

Keep source selection separate from allocation policy. A zero lower bound
uses `NextBatch`. An ordinary source can still refill a batch that needs to
skip older slots. The routed local path must continue rejecting a returned
base that does not clear its lower bound. A reservation-required request
must never fall back to an unreserved allocation. Keep reservation metadata,
leadership checks, remote retries and timestamp issuance unchanged.

## Verification

Test ordinary and lower-bound-aware sources with zero and positive minima,
including an insufficient base, allocator errors and required reservations.
Check existing TSO and wiring tests under the race detector and run the
scheduled Jepsen stress suite. Compare batch allocations with a benchmark.
