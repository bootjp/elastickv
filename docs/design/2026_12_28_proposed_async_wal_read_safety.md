# Linearizable reads during authenticated WAL verification

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Scope

Use the existing ordered storage actors with ELASTICKV_MVCC_ASYNC_STORAGE=1
on provisioned groups without native admission. The disk worker owns the
full Save, including all physical witnesses, synchronization and confirmation.
There is one active writer. Queued appends may be outstanding. The owner
can admit ReadIndex requests and process quorum responses concurrently.
No change to the default, receipt format, native admission or lease reads.

## Safety

A local disk task belongs to one pipeline instance and its completion stream.
Only a successful, in-order completion can make a disk fence available to
an apply task. Close and join the old actors before reusing their storage.
A failed check stops publication. Never move an apply fence forward on error.
Never complete a new read from a terminal pipeline. Quorum ReadIndex must
cover invocation and local apply must cover the returned index. Snapshot and
configuration transitions continue to block publication. A read needing a
newer commit waits even if the quorum round already finished.

The Lean model covers a fixed configuration, ordered successful ordinary
appends, applied prefixes and a shutdown/reopen abstraction. Snapshot and
membership protocol internals, physical verification, crash recovery and
the Raft commitment theorem are assumptions. See lean/AsyncWALRead.lean.

## Acceptance

Hold a later Save while processing a quorum read of an earlier applied prefix.
Check that a read of a later prefix cannot finish early and failed verification
cannot release the dependent apply. Verify stale and duplicate completions.
Compare synthetic Redis GET and DynamoDB GetItem against identical restored
groups in separate loopback namespaces. Retain synchronous deployment until
isolated acceptance and operational review. Roll back by restarting with
the existing setting disabled after draining storage actors.
