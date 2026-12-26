# Identify individual mutations in RawKV and Redis Jepsen apply traces

Status: Proposed
Author: bootjp
Date: 2026-12-26

## What failed

Issues #1584 and #1653 need to distinguish an incorrect reply from a
write that was rejected, applied to a different position, or later hidden.
This proposal fixes two gaps in the evidence available after a fault.

On an unprotected three-node cluster the server installs WithRouteHistory
for its data group. Only a protected group receives WithRaftBootstrapIdentity.
The RawKV apply logger used the latter alone. In a local pause and transfer
run on e3a7e0ff4, all 3,081 apply records named group zero while all put
replies named group one. A Raft index alone is local to one group.

A Redis list trace reports the item sequence and transaction timestamps.
Two lists can use the same sequence in the same EXEC. The current records
cannot identify which of those mutations contains a particular acknowledged
append. A second problem is distinguishing deletion from insertion at the
same sequence.

## Changes

1. Use the configured FSM shard group for both traces. Retain the bootstrap
   group as a fallback when no shard group is installed. If both are absent,
   keep zero as unknown. Never infer a group from the current key route.
2. On raw apply, retain the existing opt-in and the outcome for each
   request. Include the zero-based request and mutation positions in the
   decoded Raft batch. The assigned commit timestamp comes from the applied
   request. Join an acknowledged put by group, Raft index, operation and
   both existing fingerprints, and retain all candidates if ambiguous.
   A route change or missing log can leave the join unresolved.
3. On the existing one-phase list trace, add the group and mutation
   operation. The stored sequence and retry fields retain their meanings.
   Add key and value fingerprints only when both ELASTICKV_LIST_TRACE=1
   and ELASTICKV_JEPSEN_LIST_FINGERPRINTS=1 are set. Use the logical list
   key without the physical prefix or sequence. Record the exact value
   fingerprint only for PUT. Use the existing rawtrace fingerprint format.
   The hosted Redis fault workload sets the second flag for synthetic input.
   No other adapter enables it. Existing trace-only deployments continue to
   omit identifiers for user keys and values.

   A list record describes an input mutation and its transaction outcome.
   A deduplicated retry can return success without writing a new version.
   A later mutation in the same request can replace or delete an item.
   Check the dedup flag, sequence, and final stored order before inferring
   that an append persisted.
4. Do not change admission, routing, timestamp assignment, retries, the
   transaction response, the on-disk format, or any checker result. The
   logger can only report requests that reach its current instrumentation.
   Missing apply events, including rejections before that point, are not
   evidence of a lost write. The list trace covers one-phase list item
   mutations on this path, not all Redis data layouts.

## Operational limits

Fingerprinting is for synthetic test data only. Repeated inputs are
linkable and small numeric domains are easy to enumerate. Never enable the
additional flag on real user data. No raw keys, values or unfiltered
errors enter these fields. The work is proportional to the number of
traced mutations and the bytes fingerprinted. Unset the diagnostic flags
to remove this cost. No migration is needed.

## Validation

- Reproduce the wrong group on an FSM with route history and no protected
  identity. Check fallback, unknown identity, suppressed traces, batched
  outcomes and offsets.
- Disambiguate two list keys at the same sequence and repeated values,
  check removal and failure records, and verify neither flag alone
  discloses either list fingerprint. Check the hosted environment by
  adapter and fault.
- On three loopback servers, inject six-second pauses and leader transfers.
  Compare the synthetic workload's successful RawPut operations with
  commit indexes and applied timestamps. For Redis, match the successful
  list tokens to apply events and read the final lists from all endpoints.
  Preserve indeterminate histories and run the full scheduled stress suite.

A successful run validates the new evidence. The historical anomalies
remain open until a failing history identifies a causal mechanism.
