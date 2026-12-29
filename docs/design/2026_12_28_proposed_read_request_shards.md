# Bind the shard store to each read request

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Request-owned store

A read request keeps the same storage interface from construction through
close. Record the optional `*ShardStore` pointer and its type-match bit in
`NewReadRequest`. A typed nil pointer still has the matching dynamic type.
Keep `st` for generic reads and identity comparisons. Create child requests
through the same constructor.

Use the bound fields for prepare proofs, stable read setup, scope validation,
target selection and versioned reads. Resolve routes, target membership and
engine state at read time. No timestamp, route or leader decision is cached.
Keep pin ownership, close ordering and context validation intact.

For an empty stable target set, reject a typed nil shard store with
`ErrReadSnapshotUnissued` before inspecting its prepare drain. Ordinary
reads and nonempty target sets keep their existing floor checks.

## Cost and verification

The request gains one pointer and a bit that can share existing padding.
Measure request creation and verify the sharded and unsharded paths,
including typed nil classification, foreign stores and forwarded read
metadata. Run request and snapshot tests under the race detector and the
scheduled Jepsen stress suite.
