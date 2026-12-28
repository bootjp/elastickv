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

## Proof and implementation correspondence

Run `cd lean && lean -DwarningAsError=true AsyncWALRead.lean` with the
pinned toolchain. The model concerns a single group. It uses relative
indices from an authenticated base and unbounded counters. An epoch denotes
a pipeline instance, not a Raft term.

| Model | Implementation obligation |
| --- | --- |
| issue | queuePipelineAppendWork assigns an owner and sequence before dispatch. |
| successful receipt | The disk actor returns success only after persistAsyncStorageAppendWithRoutes finishes. For an ordinary WAL update this includes mvccWALJournal.applyPreparation, sync, readback and confirm. |
| receive | consumePipelineDisk checks the owner and the next issued sequence on first receipt. A failed ordinary append cannot advance diskRetired. An error terminates normal processing via beginPipelineShutdown. |
| needs and applyBatch | The apply queue captures diskIssued. flushPipelineTasks checks diskRetired and authorizeMVCCApply checks the authenticated committed entries before applying. |
| CanRead | handlePipelineReadStates records the quorum target. resolveReadyReads waits for the locally applied prefix. The priority turn only changes admission order. |

The invariant is inductive over any number of worker completions. The
same_observations theorem erases outstanding jobs and constructs a serial
execution with the same ordered pairs of read targets and applied prefixes.
The safe_linearizable_read theorem additionally requires a valid quorum
sample during the request, an exact view of a committed prefix, and a
history refined to individual log positions. It covers the full prefix
observed even when application passes the target. It does not establish
quorum correctness, prove that an adapter pins such a view, or imply
linearizability for eventual DynamoDB reads. The proof does not guarantee
progress, bound latency, or verify the Go memory model. Special disk jobs,
configuration changes and snapshot barriers remain separate obligations.

## Isolated comparison

Three voters ran on one host in a loopback-only namespace with a 9 GiB
memory ceiling and a 4.5 CPU quota. Both runs started from separate copies
of the same recovered state with read-only snapshot files. The client
targeted the elected leader in each run. Runtime stacks confirmed the
storage pipeline was absent on all three baseline nodes and active on all
three candidate nodes. Each Redis phase lasted 45 seconds and each DynamoDB
phase lasted 35 seconds. Reads paused 250 ms between responses and the next
request. One optional writer updated a different key with a 500 ms pause.

Baseline is 147c024f5 with the option off. Candidate includes the owner
changes with the option on. Cells show successful reads, p50 and p95 in ms.
No measurement errors occurred.

| Read | Baseline n / median / p95 | Candidate n / median / p95 |
| --- | --- | --- |
| GET | 167 / 1.0 / 131.7 | 179 / 1.3 / 1.6 |
| GET with SET | 148 / 36.8 / 142.0 | 168 / 1.4 / 111.3 |
| Eventual GetItem | 135 / 1.5 / 87.0 | 139 / 1.8 / 2.3 |
| Eventual GetItem with PutItem | 107 / 93.8 / 159.6 | 128 / 2.0 / 137.7 |
| Strong GetItem | 132 / 2.0 / 218.7 | 138 / 2.6 / 4.6 |
| Strong GetItem with PutItem | 97 / 39.2 / 317.6 | 127 / 3.0 / 143.6 |

SET median increased from 161.1 to 197.0 ms and p95 from 371.0 to 391.6 ms
(65 and 62 writes). PutItem counts were 36 and 36 for eventual reads, 34
and 35 for strong reads. First election took approximately 273 and 347
seconds from process launch. One run per mode, different elected leaders
and varying warm-up times limit inference. These results do not isolate
the scheduling change from the effect of enabling the existing pipeline.
