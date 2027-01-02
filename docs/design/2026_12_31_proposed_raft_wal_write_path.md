# Remove WAL readback from ordinary Raft saves and reduce request stalls

Status: Proposed
Author: bootjp
Date: 2026-12-31

## Decision

For provisioned MVCC groups, let an ordinary save complete after the authorized
update, native WAL bytes, and authenticated recovery record are durable. Compute
the expected physical digest while writing. Read and verify the retained files
at recovery and checkpoint boundaries, and check them independently in the
background. Keep the recovery journal, explicit sync, ordered storage
completions, Raft quorum rules, and apply checks.

This changes **when we detect silent storage corruption**. A successful save
will no longer certify that the old prefix and the latest append could be read
back at that instant. A replica may acknowledge an append and apply the correct
in-memory entry before discovering that its disk copy is damaged. This trade-off
requires a new receipt version. Keep the existing format and behavior for
existing generations until explicitly migrated.

The first experiment changes only ordinary saves. Measure the remaining waits
before separately changing apply scheduling, sync frequency, leader transfers,
HLC recovery, or DynamoDB writes. Each of these changes needs its own control.
No production setting, automatic migration, or lease duration change is part
of this proposal.

## Why one change will not remove all latency

The December incident had several transitions. Times are JST. The averages below
are for successful SMEMBERS requests. They exclude errors and describe different
traffic windows.

| When | Observation | Interpretation |
|---|---|---|
| Dec 28, 18:52–18:55 | Recovery provisioning activated the journal. The mean rose from 3.6 ms before migration to 2,042 ms just after. | Synchronous verification held up Raft processing. |
| Dec 29, 02:47–02:53 | Rollout #310 enabled asynchronous storage and included decoder reuse and parallel hashing. The 03:00 hour averaged 482 ms. | Raft could handle some reads during verification. A read needing a newer applied index still waited. |
| Dec 29, morning to night | With the same build and leader 0, hourly samples rose from 97 to 183 ms while renewal failures declined. | Increasing retained bytes are a plausible contributor. A count of renewal errors alone does not explain the trend. |
| Dec 30, 00:24:23 | During #320, leadership moved from 0 to 1. The mean was 173 ms at 00:22–00:24 and 1,331 ms at 00:26–00:33 after 0 rejoined. | Placement, quorum partners and restart contention can expose the existing cost. Holding placement and history fixed did not reproduce the jump from the #320 code change alone. |
| 00:24:37–00:24:39 | Leader 1 lagged by three applied entries with about 11.8 s left on its HLC ceiling. Slow reads preceded its renewal timeout. | The timeout is consistent with a stalled proposal. Exhausting the ceiling later can add recovery waits. The three entries were not identified. |
| From 00:33:22 | The first observed segment cut occurred on 0. | Repeated multi-segment decoding could prolong the incident. It occurred after the initial jump. [Decoder continuation](2026_12_30_proposed_wal_multisegment_resume.md) still reads the retained bytes. |

In one isolated single-segment run with CPU contention, six saves took 5.231 s,
including 5.213 s in verification. This establishes that verification can
dominate a save. It gives no end-to-end speedup estimate.

A separate isolated PutItem on three CPU-constrained processes with two WAL
segments took 17.208 s at the client. Rounded, mutually exclusive intervals
were 2.034 s for seven read boundaries, 3.811 s waiting for commit,
7.561 s from Ready to apply start, 3.765 s acquiring apply authorization,
and 0.036 s elsewhere. The seal and mutation each waited for Raft. A later
save held the storage lock while the earlier entry sought authorization.
Verification overlaps these intervals. Adding it again would double-count it.
The production PutItem observed at 17.492 s lacks a per-stage trace.

## Storage contract

The [current journal](../../internal/raftengine/etcd/mvcc_wal_journal.go)
persists a preparation, calls the native writer, syncs the WAL and its
directory, reads the synchronized result, and confirms it. Its
[physical digest](../../internal/raftengine/etcd/mvcc_wal_recovery_receipt.go)
places the segment length before the data. Appending changes that header.
Resuming a protobuf decoder still leaves the prior bytes to hash.

[TiKV v8.5.0](https://github.com/tikv/tikv/blob/v8.5.0/components/raftstore/src/store/async_io/write.rs#L902-L916)
passes a batch through its [Raft Engine adapter](https://github.com/tikv/tikv/blob/v8.5.0/components/raft_log_engine/src/engine.rs#L663-L673).
The [pinned engine write path](https://github.com/tikv/raft-engine/blob/de1ec937529e3a88e093db0cf0d403522565fe64/src/engine.rs#L140-L221)
appends batches, syncs when required and updates in-memory indexes without
scanning retained history. Adopt this division of work. ElasticKV still needs
the local generation, authenticated prefix, uncommitted suffix and replayable
preparation specified in the [MVCC recovery design](2026_12_11_proposed_memcomparable_mvcc_keys.md#ordinary-raft-wal-updates-and-recovery-after-interruption).

| Event | Required evidence before proceeding |
|---|---|
| Ordinary entries, suffix replacement, HardState or route-only change, including a segment cut | Authorized immutable update, complete writer output, successful syncs, authenticated v2 commit. Zero reads of old or newly written WAL payloads by the save. |
| Open, recovery, adoption, restore, offline export from the WAL | Independently authenticate and decode the selected physical interval and snapshot base before use. |
| Local checkpoint or configuration checkpoint | Verify the old interval before dropping any part. Verify the new marker, files, retained suffix and new base before publication or reclamation. |
| Snapshot send | Pin a committed generation and descriptor. Validate the selected snapshot and referenced FSM bytes against the authenticated base. Reject a failed transfer before the receiver publishes it. Unrelated later WAL appends do not require a scan per send. |
| Snapshot receive or new learner generation | Validate incoming files, lineage, membership and the new WAL origin before switching generations or advertising success. |
| Background inspection | Independently compare a pinned disk prefix with the expected digest. A scan cannot advance a durability fence. |

### Writer output and receipt v2

Use a narrow extension to the pinned native etcd WAL writer. The current
`Storage.Save` and `Sync` return errors only. They cannot report byte spans or
the exact end of a buffered record. Prototype an observer in the isolated
writer dependency first. Keep the existing etcd file format and decoder.
Review the maintenance cost of carrying that change before integrating it.

* Feed the observer the actual framed bytes accepted by the encoder, including
  length, CRC and alignment, before buffers are reused. Stream them into a
  candidate digest. Count only complete writes. Cross-check the final flushed
  offset on the writer descriptor and record any truncation, cut, final name,
  rename and directory sync. Include the CRC, metadata and repeated HardState
  at the start of a new segment. No reconstructed protobuf stream, file size
  of a preallocated file, or guessed cut position can serve as this evidence.
* Bind the observer to one storage owner, generation and sequence. Match entry
  and state payloads to the prepared update, including protobuf presence and
  verified route extensions. Validate native control frames separately.
  Fail the save on missing output, extra records, gaps, partial writes,
  mismatched state, or an unsupported transition. Keep all speculative state
  private until sync and commit succeed.
* Use the existing SHA-256 and authenticated journal machinery. Assign separate
  v2 record types and authentication domains. Cover version, record kind,
  key ID, group, lineage, replica, generation, enrollment, activation, protected
  identity, sequence, predecessor, preparation tag, and all boundary fields
  applicable to each record. Keep the existing canonical and size checks.
  An ordinary commit carries an **expected** digest. Never set a v1 observed
  digest from the write stream.
* Order segments by their validated native sequence. For each segment hash
  the bytes from offset zero to the exact record end. Fold its canonical name,
  end offset and digest into a running digest of the ordered segments. Use
  distinct versioned domains for segment and list, length-delimited names,
  fixed-width big-endian lengths and fixed-size digests. Keep the sealed
  prefix accumulator and active segment hash state in memory. Finalize a copy
  for the current receipt. On a cut, fold the sealed segment once and start the
  new one. Rebuild both accumulators from disk on open or change of base.
  Verify zero padding separately at inspection boundaries. Exclude unused
  preallocation from the digest.
* The commit binds the first and last retained names, last record end,
  expected physical digest, snapshot base, full HardState digest, last index,
  committed and uncommitted digests. Persist no implementation-specific
  hash continuation. The independent reader must reproduce the same boundary
  with arbitrary read buffer sizes and without consulting the writer cache.

### One ordinary save

1. Serialize under the existing owner. Encode routes before preparation in
   [native storage](../../internal/raftengine/etcd/wal_store.go). Freeze the
   exact update and derive its logical result from the last confirmed state.
   Reject a committed overwrite, gap, invalid term or vote, commit regression,
   or commit beyond the projected tail. Preserve entries when only HardState
   changes. Keep the distinction between unchanged and explicitly empty routes.
2. Persist the authenticated next preparation with the previous receipt tag,
   exact ordered update and expected logical result. Sync its temporary file,
   rename and sync the parent before touching the WAL.
3. Append once. Require successful native sync including commit-only updates,
   and the existing directory durability steps. Validate the writer evidence.
   A segment cut stays in this operation even if it creates a new file.
4. Atomically replace and sync the authenticated v2 commit and its parent.
   Remove the preparation and sync the directory. Publish the new immutable
   entry view, logical continuation, writer accumulator and completion in order.
   Preserve [the async publication rules](2026_12_28_proposed_async_wal_read_safety.md)
   on both synchronous and asynchronous storage paths. The local journal
   sequence and Raft `HardState.Commit` are different counters.
5. A failed step latches the error, stops new work and freezes the disk fence.
   A failure after commit publication can leave a durable operation with an
   unknown caller result. Resolve it on reopen. Never retry through a weaker
   storage path or acknowledge a later sequence across the failed one.

Retain immutable committed entries in chunks and copy only changed suffixes.
Reuse the logical committed hash continuation. Charge retained buffers to
the storage budget until their last reader releases them. The target cost is
proportional to newly encoded bytes and the affected uncommitted suffix.
A long uncommitted tail can still be expensive. Benchmark it independently.

## Recovery and corruption

Use the [existing staged recovery order](../../internal/raftengine/etcd/mvcc_wal_redo.go)
with an independent v2 reader. Before starting Raft, admitting traffic or
permitting repair, authenticate the current commit against the separately
provisioned identity. Validate segment order, exact ends, framing, padding,
CRCs, marker, snapshot digest, metadata, routes, full HardState and both
logical ranges. Compare the computed physical digest with the expected one.

| Durable files after interruption | Recovery action |
|---|---|
| Commit only, possibly with a temporary preparation | Require an exact match of the selected WAL and committed end. Ignore only an unpublished temporary file. Reject unexplained extra records. |
| Canonical preparation for the next sequence | Check its binding, predecessor and tag. Copy and verify the exact previous physical prefix in a staging directory. Ignore a partial new append only beyond that end. Replay the authorized update once from the old prefix. |
| Interruption during redo, cut, or directory exchange | Retain every file needed to reconstruct the previous prefix. Repeat from that prefix, including the old uncommitted tail. Never append a second copy to whatever happened to survive. |
| New commit and matching stale preparation | Verify the complete new image and its preparation tag, then remove the stale preparation. No second replay. |
| Missing or mismatched committed bytes, unexpected sequence, invalid binding or authentication | Stop publication, preserve evidence, isolate this replica and rebuild from an independently verified healthy source. A pending preparation cannot repair damage to the previous committed interval. |

After redo, sync and independently read the rebuilt files, compare with the
prepared logical result and authorized record order, atomically exchange, sync
the parent, then publish the new receipt. For example, a crash after writing
only `101:b` while replacing `[101:a]` with `[101:b,102:c]` must recover
the complete replacement. An update acknowledged before the crash must
survive in the Raft-committed prefix. An acknowledged local uncommitted
replication entry remains subject to Raft conflict resolution.

For [local checkpoints](../../internal/raftengine/etcd/mvcc_wal_checkpoint.go),
pause preparations, pin the FSM view and verify the **previous** receipt
before switching bases. Recheck authorization and the retained interval
including the new marker before publishing. Keep the existing in-flight
configuration fence. [Received snapshots](../../internal/raftengine/etcd/mvcc_snapshot_install.go)
use their own fully verified generation switch. A sender pins the snapshot
files until transfer finishes. For streaming sends, verify the stream against
the pinned digest and require final validation before installation. An
incomplete or mismatching stream must never count as success.

Run a rate-limited scrub on a pinned generation, sequence and record end.
Coordinate pins with [reclamation](../../internal/raftengine/etcd/wal_purge.go).
Allow later appends beyond that end. Inspect active-file zero padding only
while the writer is quiescent. Validate immutable sealed files in full.
Release pins on cancellation and join readers before generation replacement.
Compare against the pinned receipt even if the head advanced. A mismatch
in the active generation latches failure, stops new admissions, invalidates
read authority and quarantines the replica. Set a maximum uninspected age
and byte budget before rollout. On overrun stop new admissions and perform
an exclusive check. Separate the byte limit from the full inspection deadline.
At the byte limit, resume a verified physical digest from the last checked
record end. Read all subsequent frames and check padding across segment
cuts. Compare the result to the current authenticated receipt before
clearing the byte debt. A write may overshoot the limit by one batch.
A suffix check cannot discover later damage to an older prefix. It must
never advance the full inspection deadline or qualify a replica for rollout.
At the age limit, verify the full interval even under continuous writes.

Assume reliable sync and directory ordering, exclusive writer ownership,
correctly authorized Raft updates and independently protected keys. Existing
exclusions for compromised keys and whole-state rollback remain. Silent
corruption across all surviving copies can cause data loss. Replication,
scrubbing and quarantine reduce exposure but cannot prove a damaged copy
recoverable. If immediate detection on each save is required, retain v1.

## Independent follow-up changes

### Reduce apply and sync waits

Measure the [storage pipeline](../../internal/raftengine/etcd/engine_storage_pipeline.go)
queue, wait for the disk fence, wait for `native.mu`, authorization and FSM
execution separately. First keep the existing lock. If a later save still
blocks an earlier committed apply, publish a read-only committed view at
each successful ordered completion. Pin the view for the exact apply range.
Check owner, generation, applied cursor, disk fence, entry equality and
failure latch atomically before granting permission. Keep the comparison
against the whole batch. A newer receipt may extend the committed prefix,
never replace it. Serialize checkpoint, configuration, shutdown and generation
changes against outstanding pins. Bound bytes and stop intake on exhaustion.

Count file and directory syncs by purpose. An optional second experiment
lets the writer report precisely which bytes a successful internal sync
covered. Suppress a redundant explicit WAL sync only when the same owner
and sequence have coverage through the last frame, including any cut.
Commit-only updates can lack an internal sync. Never infer coverage from
`Save` success. Preserve preparation, rename, directory and commit ordering.
Evaluate group commit separately, with no timer, preserving each response's
sync obligation and failing every dependent completion on error. The earlier
commit-only batching prototype is excluded from the baseline and v2 trials.

### Make planned transfers less disruptive

Extend the existing [eligible-target selection](../../internal/raftengine/etcd/engine.go)
for planned handoffs only. Retain membership, term, pending configuration
and replication lag checks. Compare fresh target-reported applied lag,
disk queue age, sync latency, snapshot activity and resource pressure.
The leader's peer match index alone cannot certify remote application.
Rank already eligible targets with a healthy quorum partner. Revalidate
immediately before transfer, defer a discretionary move if samples are stale,
and wait for the new leader to serve a bounded read and catch up before
restarting another member. Never use these hints to authorize reads, force
an election outcome or prevent automatic failover. Test every surviving pair.

### Bound HLC recovery contention

[Periodic renewal](../../kv/sharded_coordinator.go) already limits in-flight
renewals per group. Preserve that limit and the existing timestamp-group
selection. Separate admission rejection, proposal timeout, eventual apply,
ceiling exhaustion and read-lease warming. Record headroom at each issuance.
A late commit can advance the ceiling after the proposer timed out. Never
warm a read lease solely because a delayed entry was observed.

If exhaustion remains material, replace waiting unconditionally for
`hlcRecoveryMu` with a shared recovery attempt and cancelable waiters. Bind
the attempt to coordinator lifetime, authority generation and the selected
target set. One caller's cancellation detaches only that waiter. Bound and
join the underlying attempt on shutdown. On wakeup, recheck authority,
blocking conditions, required admission results and the actual applied
ceiling. Issue only through the existing fenced allocator. Preserve rejection
on expiry, leadership loss or incomplete required coverage. Measure whether
a bounded reservation for renewal admission helps under saturation without
starving client work or reordering accepted log entries.

### Reduce PutItem round trips without losing the snapshot seal

Trace [item planning and completion](../../adapter/dynamodb_item_write.go)
and [seal dispatch](../../adapter/dynamodb_locks.go) together. Record migration
and item-lock waits, generation reads, pre-seal floor, seal and mutation Raft
indices, commit, apply, post-write generation check, cleanup and retries.
Reuse a schema or read result only within the same authorized timestamp,
generation and route. Keep the fresh check after writing. Split same-key
contention, seal-bucket collisions and unrelated-key traffic.

A conditional write, old-value return, secondary-index maintenance, legacy
location cleanup, migration or multiple groups stays on the existing path.
Even an unconditional PutItem currently reads the old location. An isolated
one-proposal experiment requires a single owner for the item, seal and all
authoritative guards, a canonical location, no dependency on old values and
a leader-issued timestamp. At apply, validate generation, ownership, locks,
OCC and the existing seal, then persist the seal advance, item mutation,
deduplication result and applied index atomically. All replicas must support
the command. Keep the [seal conflict rule](2026_10_11_partial_dynamodb_snapshot_seal.md)
for an older allocated write proposed late. A ReadIndex alone cannot detect
that writer. Include delayed proposals, GC, table recreation and leader loss
in the proof and tests. If these preconditions cannot be demonstrated, retain
two proposals. Fall back only before dispatch or on a proven no-effect result.
Resolve uncertain outcomes through [existing attempt identity and deduplication](2026_06_03_implemented_dynamodb_onephase_dedup.md)
before any new attempt.

## Compatibility and rollout

1. Ship strict readers and offline tools first. Continue writing v1. Require
   old binaries to reject v2 at the canonical commit path, including after
   a crash. Validate provisioning, enrollment, learner genesis, backup,
   restore, snapshot exchange, purge and repair tools before enabling v2.
   Keep receipt version independent of MVCC key format.
2. Exercise new synthetic generations first. For existing data, require
   exclusive offline ownership, resolve any preparation and full-verify v1.
   Compute both digests over the same pinned files. Publish a v2 transition
   record binding the v1 tag, next sequence and unchanged identity and log.
   Replace the canonical commit atomically and sync the parent. On interruption
   accept only the valid selected old or new record. Retain the independently
   provisioned origin. Never reset sequence or silently recreate a lost record.
3. Keep a v2 mode that fully rereads every save for regression isolation and
   immediate operational fallback on a healthy replica. On a mismatch, isolate
   it. For binary downgrade, quiesce, resolve pending work, verify v2 in full
   and perform an explicit authenticated reverse conversion under exclusive
   ownership. Require the old reader to validate the regenerated v1 receipt
   before resuming. If the identity or generation cannot be represented, use
   a verified rebuild. Never restore stale receipts over a newer WAL.

## What the Lean model establishes

[WALSegmentFold.lean](../../lean/WALSegmentFold.lean) compares a writer that
holds two accumulators, a name and an offset with a scanner that folds all
retained files. `receipt_matches_full_scan` proves equal results for arbitrary
sequences of byte chunks and cuts, including rejected offsets. The result
assumes both sides see the same bytes, names and cut preambles from a verified
starting point. It is independent of the concrete hash implementation. It
does not establish that bytes on a faulty disk match the writer's output.

[WALWritePath.lean](../../lean/WALWritePath.lean) represents one provisioned
generation between verified bases. It separates the expected receipt, synced
writer output, actual disk, completion visible to the owner, and applied
prefix. A frame stands for a whole authorized append. A preparation binds
the prior symbolic history and its next frame. The model computes suffix
replacement and promotion to the committed prefix. Its independent disk may
change before or after a save.

| Claim | Evidence and limit |
|---|---|
| Local persistence order | `invariant`, `commit_requires_sync`, `ack_covers_sync` and `apply_covers_sync` bound the released prefix by receipt and sync. `normal_save` constructs the successful path without a disk equality premise. |
| Crash and redo | `recoverable_after_crash` constructs a successful recovery after any finite reliable trace and crash. `interrupted_redo_example` exercises a second crash during replacement. `freeze_until_verified_open` keeps the publication and apply cursors fixed until verified reopen. |
| Previously applied data | `ack_survives_reopen` and `applied_survives_reopen` preserve the Raft-committed prefix at any successful reopen, even with damage events. Recovery can refuse to open. Uncommitted entries remain replaceable. |
| Delayed detection | `silent_damage_counterexample` changes a confirmed frame before a subsequent successful save. The durable receipt and disk then differ. Neither redo nor reopen can accept the damaged image. `detected_fault_cannot_publish` keeps a detected failure quarantined within this generation. |
| Concurrency | `scrub_while_appending` checks prefix stability on reliable storage. `pinned_apply_matches_later_receipt` preserves the compared bytes and `prior_pin_rejected` rules out reusing a pin across worker lifetimes. The model assumes an atomic grant, valid pin ownership and serialized publication. |

[RaftWriteGuards.lean](../../lean/RaftWriteGuards.lean) checks local rules
for the independent follow-ups. Sync evidence must cover every supplied file
through its required end. Candidate ranking cannot bypass voter, term, recent
activity or replication lag checks. A waiting HLC caller must use the current
applied ceiling and honor cancellation, authority and logical overflow. The
single-bucket PutItem rule advances seal and item together, rejects an older
writer and makes exact redelivery a no-op. `floor_alone_is_insufficient`
exhibits a writer still allowed by an unchanged seal after a floor read.

Run `make lean-check` with the version in [lean-toolchain](../../lean/lean-toolchain).
The three files also run individually with `lean -DwarningAsError=true`.
As negative controls, omitting a cut preamble, dropping sync evidence, trusting the receipt at reopen,
keeping a torn suffix during redo, ignoring the segment identity at a cut,
using a proposed HLC ceiling, and omitting the seal advance each break a
corresponding proof in a temporary copy.

**Limits.** The model treats authentication as exact symbolic binding,
assumes the supplied sync obligations are complete and treats each durable
replacement as atomic. It abstracts failed I/O as closing the worker at the
last durable step. It omits real byte encoding, filesystem behavior, torn
file metadata, key management, end-to-end elections, multi-group transactions,
full deduplication and progress. The auxiliary guards assume fresh authoritative
inputs. The separate [async model](../../lean/AsyncWALRead.lean) and
[migration model](../../lean/MVCCMigrationSafety.lean) still rely on their
own physical verification assumptions. Bridging these models to v2, proving
the generation switch and checking Go conformance remain release work.

## Verification and release criteria

Use isolated synthetic fixtures only.

* **Differential storage checks.** Compare independent full decoding after
  each generated operation with the predicted v2 boundary. Cover empty and
  commit-only updates, route changes, terms, votes, suffix overwrites, cuts,
  configuration changes and both snapshot paths. Exercise short writes,
  sync errors, truncation, nonzero padding, stale generations and corrupted
  old or new bytes. Crash before and after each sync, rename, exchange and
  cleanup, and again during recovery. Verify an acknowledged committed
  prefix or refuse startup. Require identical accepted logical state on
  healthy storage and zero publication of known mismatches.
* **Cost checks.** Count WAL payload bytes read per ordinary save, including
  cuts, separately from scrub, checkpoint and reopen. Require zero in v2.
  Cross-check at the file I/O boundary. Compare empty, 42 MiB, one and
  multiple segments at fixed append and pending-tail sizes. Track bytes
  hashed, allocations, sync counts, retained pins and inspection backlog.
  Fail if ordinary work grows linearly with retained committed history.
* **Request checks.** Run matched three-node trials of v1, v2 with full
  readback and v2 without it. Fix logical and physical history, leader,
  peers, CPU allocation, storage, request sequence and offered load within
  each comparison. Rotate all leaders and exercise transfers, follower
  recovery and one-node loss separately. Alternate order for at least five
  paired runs per condition. Use warm-up and at least 30 minutes of steady
  load for release evidence. Add each follow-up independently. Include
  SMEMBERS, SET and PutItem, single and concurrent clients, clean and
  contended keys. Report counts, failures, unknown outcomes, throughput,
  p50/p95/p99 and the worst handoff window. Never add overlapping
  [phase quantiles](2026_12_29_proposed_raft_phase_latency.md).
* **Decision.** Require a reproducible reduction in long-history latency,
  no increase in failures or unbounded queues, and no meaningful short-history
  or handoff regression against repeated control runs. Set numeric latency
  budgets and maximum detection lag from controls before release trials.
  Reject changes that improve only successful-request latency by dropping
  work. Require race, recovery, rolling-version and Jepsen coverage including
  lost replies and partitions. Record missing evidence explicitly.

An ordinary-save win does not establish API success, operating limits or
safe migration. Keep independent performance and durability decisions.
