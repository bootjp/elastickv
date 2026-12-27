# KV route projection for shared reads and prefix writes

Status: Implemented
Author: bootjp
Date: 2026-12-25

## Scope

This is the separate milestone 4 review of
[adapter-independent gRPC handling](2026_12_25_implemented_grpc_adapter_independence.md).
The comparison baseline is 4735f4348, including migrated Redis list operations.
The implementation in `kv/route_projection.go` defines the logical lookups.
`kv/shard_store.go` executes them against the catalog. The FSM uses the same
conservative prefix ranges during replay as it did before this change.

The caller of the catalog lookup supplies logical keys and intervals. Keep the
mapping from physical keys in deterministic key-layout functions shared by
local reads, remote reads and offline operations. For catalog-routed operations
the engine resolves group IDs and the catalog version. Preserve raw partition resolver
priority, rejection of recognized but unresolved keys and explicit group
validation. Adapters can already choose a physical layout when encoding a key. This change does not add a client-controlled
logical key to the wire. Such an API would need to validate the binding on
every write, persist it for replay and handle legacy rows without a binding.
That wire and storage migration is a separate decision.

## Routing rules

1. Project a point read into a primary lookup and an optional legacy lookup.
   For auxiliary rows retain the logical owner and physical fallback in their
   original order. Preserve miss, tombstone and same-group semantics. Keep
   ordinary single-point reads on the direct catalog fast path.
2. Project a scan before catalog access. Distinguish an ordinary clamped range,
   an explicit full catalog, an exact lookup and ordered ranges. A projected
   lookup with no matches stays empty. Use a single catalog version for each
   set of queries in one projection. Existing promotion prechecks and
   explicit-group ownership checks remain separate catalog reads. Only the
   legacy wide-column fallback uses group alone to merge secondary routes at planning time. Legacy list delta scans
   retain logical then stored order and deduplicate with staged job and bounds
   and promoted route ID. Preserve RouteGroupID on physical rows for deletes.
   Keep disjoint staged routes, physical and logical overlaps and their ordering for later visibility checks. Preserve the
   promoted-generation override and legacy list delta owner selection.
3. Project prefix writes separately from conservative replay fence ranges.
   Preserve partial-family coverage, DynamoDB exact ownership, list delta
   ranges and bucket generation cleanup. Keep route admission, read fences,
   staged visibility, pagination and conflict decisions in the executor.
   No projection consults a listener registry, a clock or mutable catalog state.

## Validation and rollback

Pin behavior at the baseline using independent catalog fixtures. Compare
ordered group IDs, route bounds, clamp flags and missing lookups. Exercise
point fallbacks, repeated groups, mixed scans, prefix write floors, explicit
groups, forward and reverse scans, wrapped keys, local and forwarded reads.
For migrated lists compare forward and reverse pages across disjoint
intervals in one group. Compare the deletion target RouteGroupID at the
forwarding node since the gRPC response carries only keys and values.
Run the KV and adapter regression suites. A mismatch blocks rollout. Revert
the execution change to roll back. No protobuf, Raft entry or data rewrite
is required.
