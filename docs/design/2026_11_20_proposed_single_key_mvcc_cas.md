# Single-key compare-and-swap by MVCC commit timestamp

Status: Proposed. The disabled-by-default implementation includes replicated cleanup and unchanged ownership return. Adaptive source `7196894fa5` passes the full hot-key cell with zero decision-window unknowns, but still fails the primary p99 criterion. The later bounded follower-batching/storage trial stops on unknowns in the first fresh-control warmup, before a paired comparison. Neither it nor the short diagnostic overrides the primary failure or remaining adoption gates. Not ready for activation or merge. [Measured results](../evidence/2026_12_02_single_key_mvcc_cas_host_benchmark.md) · [Follower batching](2026_12_02_partial_protected_follower_append_batch.md)

Author: bootjp

Date: 2026-11-20

## Decision

Add opt-in version metadata to `TransactionalKV.Get` and a dedicated `TransactionalKV.CompareAndSwap` RPC. A client that has read a live key can replace it if that exact version is still current. A client that receives the new version in a successful write response can use it for its next edit. The data group executes the comparison and replacement through its existing single-shard one-phase commit (1PC) path.

The expected saving is a read round trip when the caller already has the version and replacement. Existing single-shard 1PC already takes one data-group proposal on a successful, unbatched attempt. CAS also takes one. The case for adoption depends on which reads disappear and how much failed contention costs.

## What TiKV does

TiKV provides two relevant operations. Its transactional `Get` accepts a snapshot version and a `need_commit_ts` flag. The returned `commit_ts` identifies the write that produced the visible value. Its separate `RawCAS` compares the current bytes with supplied bytes, or tests for absence. The response reports success and the previous value or absence. The request also has column-family, TTL and delete fields. TiKV exposes per-key MVCC history to operators through `tikv-ctl mvcc`. ElasticKV can follow that diagnostic pattern independently of the point-read API. [TiKV protocol](https://github.com/pingcap/kvproto/blob/master/proto/kvrpcpb.proto) · [TiKV Control guide](https://docs.pingcap.com/tidb/stable/tikv-control/)

ElasticKV could implement the TiKV value predicate at the same atomic storage boundary. The choice is about the guarantee the caller needs. Suppose a client reads `A@10`, and two intervening commits write `B@11` and `A@12`.

| Requested update | Outcome against `A@12` | Appropriate use |
| --- | --- | --- |
| Replace if the bytes equal `A` | Succeeds | The current content is the entire precondition. |
| Replace if the version equals `10` | Returns a mismatch | The caller's decision is valid only while its observed revision is current. |

Value CAS also supports callers that know the expected bytes without ever reading a version. Version CAS avoids transmitting those bytes on each attempt and distinguishes intervening writes of identical content. Both require an atomic check. A future TiKV-compatible RawKV operation would need its own contract for absence, previous-value disclosure, TTL, deletion and keyspace mapping. TiKV's Go RawKV client also requires callers to coordinate atomic mode across writers to a key. ElasticKV must exercise ordinary writes, deletes and CAS against the same concurrency boundary. [TiKV RawKV client](https://github.com/tikv/client-go/blob/master/rawkv/rawkv.go)

## Public contract

| Operation | Request | Successful RPC response |
| --- | --- | --- |
| `TransactionalKV.Get` | Existing key and additive `need_commit_ts`, default false | An opted-in read returns the existing value and exactly one version result: a positive `commit_ts` for a live value, or an explicit `missing` marker. |
| `TransactionalKV.CompareAndSwap` | One public key, positive `expected_commit_ts`, replacement bytes (possibly empty) | One of `applied(new_commit_ts)` or `mismatch`. The applied timestamp is the actual new version. |

Use a protobuf `oneof` for each result so that an old Get server which ignores the request flag produces a distinguishable *absent result*. An opted-in client treats that response as unsupported. A supported server returns the live version even for a zero-length value. The read snapshot selects the visible record. Its timestamp, the Raft read index, and the key's last write timestamp have different meanings. For example, a read at snapshot 50 can return `A@10`. Only 10 is a valid token for that observation. The initial API uses the existing latest transactional read. History enumeration and arithmetic updates are outside this change. [Current public schema](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/proto/service.proto#L13) · [Transactional Get](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/adapter/grpc.go#L836) · [Read snapshots](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/read_request.go#L143)

A mismatch is a normal, definitive outcome for this attempt. Missing, deleted, expired and differently versioned keys all mismatch. Zero is an invalid expected version. Replacing a live value preserves its absolute expiry and generates a fresh version even when the bytes are identical. The initial response omits the losing value. A caller that derives its replacement from current content must re-read and recompute after a mismatch. A transport timeout after submission leaves the outcome unknown. Retrying the old token cannot apply a second replacement once the original landed, but a later mismatch cannot identify the winner of the first attempt. Expose that ambiguity to the caller and disable transparent retries after uncertain submission.

The standalone RPC covers a decision based solely on the target key. A decision that also reads other keys retains its transaction snapshot and validates the complete OCC read set, including reads of absent point keys. Read dependencies outside the write shard use the existing multi-shard transaction. A range predicate additionally needs protection against insertions. Test write skew with two keys initially on: each client reads both and disables a different one conditional on the other. Independent single-key CAS operations may both succeed. Transactions validating both keys must admit at most one.

Only the exact key predicate can produce the dedicated mismatch verdict, including across leader forwarding. A store-wide commit timestamp fence can reject an unchanged target when an unrelated proposal arrives first. Check the group watermark first. Once the proposed timestamp passes the watermark, test the exact predicate before testing whether the matching head exceeds the start timestamp. A different head yields a mismatch even if it arrived between start and commit. A certified indexed route write fence returns `Aborted/CAS_ROUTE_FENCED` on both ingress paths. A missing reply stays indeterminate. Retry a proven non-effect only within the original deadline with the same expected version. Terminate the logical operation on an ambiguous submission.

## Read and apply paths

1. Carry an opted-in read through the existing snapshot, ownership and group fences, including remote reads. In memory, copy the bytes and timestamp from the same visible record under the read lock. In Pebble, decode the timestamp from the iterator key that produced the authenticated visible value. Preserve decryption, expiry and tombstone checks. If the read traverses a cache or a forwarding hop, propagate the complete result or report that version metadata is unavailable. A second latest-version lookup can pair an old value with a newer token. [Shard reads](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/shard_store.go#L293) · [Memory store](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/store/mvcc_store.go#L342) · [Pebble store](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/store/lsm_store.go#L1192)
2. Validate the public key and route one replacement to its owning group. Add an explicitly gated exact-version predicate to the replicated 1PC mutation and carry it through forwarding and replay. The coordinator issues the new commit timestamp through the normal fenced leader path. The client token never supplies the new write time or the transaction start time. Keep existing lock, timestamp and migration admission checks. [Replicated mutation format](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/proto/internal.proto#L37) · [Single-shard dispatch](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/sharded_coordinator.go#L1905)
3. At apply, inspect the latest logical record, including earlier staged writes in the same entry. Require its version to equal the expected timestamp, require it to be live at the replicated write timestamp, and require the new timestamp to advance it. Use the store's Raft-entry staging scope for the CAS request. Evaluate the predicate in that scope before recording migration progress. Stage the tracker update, replacement, preserved expiry and durable applied index in the same batch, and publish notifications after commit. On an operational failure discard the entire scope and halt apply. On a mismatch explicitly persist only Raft progress, including for an otherwise empty Pebble batch. Add a tracking-armed test which compares the tracker and user record before rejection, after rejection and after restart. A mismatch stages no user write, migration effect or notification. Applying a committed no-op still advances the applied index. Keep operational failures distinct from per-request verdicts. Check durable entry replay before evaluating the predicate again. [1PC apply](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/fsm.go#L2260) · [Pebble entry staging](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/store/raft_entry.go#L307)
4. Verify that each visible logical overwrite gets a distinct, increasing version for its key, including through leader and ownership changes. Low-level historical writes can reuse a timestamp. Permit identical replay, and audit import, restore and migration paths for same-version replacement with different data before enabling CAS. Scope tokens to a key in one cluster history. A Raft snapshot install continues the same history. An administrative rewind can resurrect an old token. Require a new cluster incarnation bound to requests after a rewind, or keep CAS disabled on that restored cluster until old clients are fenced.

## Where operations are saved

The counts below model one logical attempt after feature activation, for a leader-connected client, one data group, no retries and one write per proposal. A client RPC is one application request/response. A data proposal is one call to the data-group Raft proposer. A quorum read fence, timestamp-service call, frontend-to-leader forward and Raft replication message each have their own counter. The baseline at `6943eff8a` sends one 1PC request to `Txn.Commit`; the proposal path serializes the requests and calls `Propose`. The public `PreWrite` and `Commit` handlers at that revision are stubs. The baseline below uses working internal 1PC, behind a benchmark-only frontend where necessary. [Single-shard commit](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/sharded_coordinator.go#L2156) · [Proposal boundary](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/kv/transaction.go#L153) · [gRPC handlers](https://github.com/bootjp/elastickv/blob/6943eff8ab66143ad023629dd238906eddd5a989/adapter/grpc.go#L800)

| Work performed inside the timed update | Existing 1PC baseline: client RPCs / data proposals | Version CAS: client RPCs / data proposals | Explanation |
| --- | ---: | ---: | --- |
| Caller holds a token and replacement. Baseline opens a fresh read and submits its validated write as two client calls. | 2 / 1 | 1 / 1 | CAS removes the fresh read. Account separately for the earlier read that produced the token. |
| Same input, with the baseline read, check and 1PC submission inside one server handler | 1 / 1 | 1 / 1 | CAS can remove the handler's pre-read, its value copy and any remote storage read. Both still check storage at apply. Count the actual storage probes and timestamp allocation path on both sides. |
| Caller retains its original validated snapshot and prepared value | 1 / 1 | 1 / 1 | Charge acquisition, pin time, expiry and release in a separate full-lifecycle cell. |
| Caller must read the current value to compute the replacement | 2 / 1 | 2 / 1 | Both need the read. On conflict, recomputing requires a fresh read. |
| Supplied token is already stale when the server handles it | 1 / 0 with a fenced pre-read and early rejection | 1 / 1 with apply-only comparison | A failed CAS can consume **more** Raft work. A CAS variant with a linearizable precheck can reach 1 / 0 when it proves the mismatch. |
| Two callers observe the same version and both reach proposal before either update is applied | 2 write calls / 2 proposals across both callers | 2 write calls / 2 proposals across both callers | One winner in both designs. Initial reads are outside this row. |

Blind `Get` followed by unconditional `Put` allows a lost update. For the equivalent 1PC control, read the value and its version at one fenced snapshot, reject an unexpected version, and submit the replacement using that snapshot's start timestamp and the key in the OCC read/write set. The benchmark frontend owns the original read scope and gives the client a single-use handle bound to that key, snapshot and client. Release its pin on submission, cancellation or expiry (five seconds). Record expired handles and memory/pin time. The retained-handle arm acquires the handle alongside the original read. The two-call fresh-read arm acquires it during the timed update. The single-handler control performs the same work locally. Keep the original start timestamp through submission. Use only fenced 1PC writers and non-expiring keys in the equivalent-control trials. Verify the replicated timestamp fence on every participating node. A delayed raw write at 15 can replace the visible version at 5 after the baseline took snapshot 20 when the fence is inactive. OCC then accepts a version changed below its snapshot, while exact CAS rejects. Exercise that history separately with fence activation on and off. Require active protection across mixed raw and transactional writers before enabling the write RPC, and test identical timestamp rewrites, import, migration and TTL separately. If a fenced precheck rejects R stale attempts before submission, it can avoid R individual proposals relative to proposing all attempts. The same precheck on both designs offers no inherent proposal advantage to CAS. Compare its read cost with the proposals actually avoided.

## Adaptive pre-submission mismatch check

The 2026-12-02 apply-only hot-key run failed with unknown writes. The revised
variant uses the published local head only to decide whether a confirming read
is worth attempting. A matching head proceeds directly to the existing FSM
predicate. A different or missing local head is not a rejection certificate:
the receiver first obtains the owning group's ReadIndex fence and a pinned,
request-owned applied-watermark snapshot, then rereads that key with the same
protected version-read admission, applied catalog and migration guards. If the
confirmed version differs or is absent, the standalone attempt can return
`mismatch` without proposing a data entry. An unreadable/locked key, failed
fence, changed route or unavailable admission falls back to the existing FSM
path. The check does not run lock resolution or return a success verdict.

This is a separate sealed pre-submission certificate, not an indexed apply
receipt and not a generic retryable 1PC conflict. Dedicated CAS forwarding
carries `CAS_MISMATCH / REJECTED_BEFORE_SUBMISSION` only for the validated
standalone request. Generic Forward does not gain this meaning. Joined,
secondary and unknown-outcome errors invalidate the certificate. A failed
reply after submission remains unknown, even if a later invocation mismatches.
Startup installs the check on the receiving group's existing manager, shared
by local ingress and dedicated forwarding. Local leader ingress tries it before
write-only quorum verification and timestamp allocation; the confirming read
still performs its own ReadIndex and protected version-read capability checks.
An internal request-local mark prevents repeating the hint on the eventual
proposal path. Forwarded requests use the same check before proposal admission.
Unconfirmed attempts retain all ordinary write admission. All successful changes still pass
the atomic FSM predicate and synchronous durability boundary.

The contention revision also bounds local CAS admission to 4,096 active or
waiting attempts per data-group manager. One synchronous CAS proposal attempt
per key holds a local lane. An arriving stale token can still obtain its own
fenced mismatch without waiting for that proposal. A contender whose hint
matches waits for the predecessor, then rechecks before its own write-only
admission and proposal. Lane ownership is claimed before the final hint check,
closing the check-to-reservation race. Different keys retain concurrency.
Only fixed-size SHA-256 key digests and active completion channels are retained;
a digest collision adds contention but never substitutes a key or predicate.
No read pin is held while waiting. Cancellation, shutdown and the admission
limit reject before submission without issuing a mismatch certificate.

The local and forwarded paths share these lanes. A leadership-verification
failure releases the local lane before forwarding, so a retry back to the same
receiver cannot wait on itself. Release is idempotent and is not a commit or
noncommit proof: unknown replies remain unknown, and there is no resubmission
after an ambiguous proposal. The gate is disposable, does not coordinate
ordinary writers, and never replaces FSM atomicity or replicated admission.
The measured variant is labeled `adaptive-precheck-key-admission`; earlier
apply-only and precheck-only failures retain their original revisions/labels.

Index-only rejected entries retain synchronous applied-index persistence, but
do not hold the metadata publication lock through WAL Sync; they change no
published user head or commit watermark. Control/data-bearing entries retain
their existing publication and sync rules. Neither change enables NoSync.

Apply-only CAS remains available in explicit benchmark builds. Measure and
label adaptive-precheck separately; none of the numeric performance gates,
workload populations, deadlines or retry budgets below changes.

## Contention benchmark

**Setup.** Use three Linux voters on separate hosts, one data group with a fixed leader, a separate load generator, TLS, synchronous persistence and identical server settings. Use the sharded coordinator, record the leader timestamp allocation mode, and hold it fixed across builds. Use clean keys without secondary locks. Test fresh-read two-call 1PC, single-handler fresh-read 1PC, retained-handle 1PC and apply-only CAS. A zero start timestamp can trigger an internal latest-version probe even when the public Get disappears. Repeat with follower ingress and a separate secondary-lock-resolution fixture before attributing remote reads or proposals to the optimization. Measure optional fenced precheck CAS as a separate variant. Use the same seeded keys, payloads, traces, deadlines and retry policy. Keep the common opt-in read helper in all benchmark builds. Record revisions and settings; the following are planned experiments.

| Workload | Parameters | What it tests |
| --- | --- | --- |
| Known token and read-dependent update | Uniform over 65,536 keys; 64 B, 1 KiB and 16 KiB values; 1, 8 and 32 workers | Separate saved reads from operations that intrinsically need a read. Run once with preloaded tokens and once charging their acquisition. |
| Synchronized contenders | Give 2, 8 or 32 writers the same token and distinct replacements. Release them together, disable retries and reset between rounds. Repeat at least 1,000 rounds per cell. | Count admissions, precheck passes, submitted proposals, applied predicate evaluations and definitive outcomes. Exclude setup and reset from every counter. In a second instrumented trial park all contenders after precheck and before proposal. Require one winner among valid monotonic timestamp attempts and attribute every loser to its actual reason; retry a certified timestamp-order rejection separately when testing the one-winner history. |
| Known stale tokens | Inject exactly 0%, 10%, 50%, 90% or 100% stale tokens on otherwise disjoint keys. Use each prepared key/token pair once in a window to keep the injected fractions exact. | Isolate early rejection from races after precheck. At 100% stale, report absolute proposals and cost per attempt. Cost per success is undefined. |
| Sustained contention | Uniform keys, 90% of requests on one key, and a single hot key. Drive identical open-loop arrivals at 50% and 80% of the baseline saturation rate. | Measure queueing, deadline misses and useful throughput. Run both single-attempt mode and a recompute loop capped at four attempts with identical seeded backoff and one end-to-end deadline. |

For sustained runs, warm up for 30 seconds and measure at least 120 seconds. Alternate build order over ten matched pairs. Count logical updates separately from attempts. Capture client RPCs by method, internal forwards, timestamp calls, ReadIndex operations, data proposals, committed entries, writes per entry, comparison reads, bytes sent, server CPU and allocations. Record injected staleness as an input label. Classify each attempt by the returned verdict so an injected-stale attempt rejected by the timestamp fence counts as a fence rejection. Publish applied updates/s, RPCs and data proposals per attempt **and per successful update**, and p50/p95/p99 from scheduled arrival through the final outcome. Report successes, mismatches, exhausted retries, unsent or timed-out requests and unknown outcomes separately. The pinned implementation submits transactional requests individually. Its raw batcher combines raw requests only. Distinguish commands per proposal, proposals per committed entry and entries per durable flush. Count internal RawGet, RawLatestCommitTS, Forward, ForwardCompareAndSwap and RaftAdmin.Status by method. Include membership lookup, capability probes and timestamp-service traffic in the end-to-end latency and internal RPC totals. Report first-use activation proposals and reads separately from steady state. Separate rerouting, timestamp rejections, exact mismatches, locks and unknown outcomes. Reconcile counters with the history of each successful change.

**Decision rule.** Correctness gates rollout. In the known-token two-call comparison, verify the predicted change from two client RPCs to one and one data proposal on both sides. Use the single-handler 1PC control for the performance decision. For the primary cell, use 1 KiB values, eight outstanding workers, leader ingress, known tokens prepared outside the measurement, and uniform disjoint per-worker key partitions. Update the cached version from each successful response in every arm (the fixture exposes the 1PC commit timestamp). Warm up the same way before each measurement. Replenish a rejected token only through a counted read. For the retained-handle arm count reacquisition when the handle is consumed. Also publish acquisition-inclusive results.

Calibrate using the single-handler 1PC control. Double the offered rate from 16 logical updates/s until a 120-second window achieves less than 99% on-time successes, then use bisection to within 5% of the highest passing rate. Run the primary and each hot-key cell at 80% of its own control's calibrated rate (50% is diagnostic), with a 1 s deadline measured from scheduled arrival, including queue time. If the worker cap delays dispatch, count queueing and every unsent request. Freeze rates, traces and seeds before candidate runs. Hot-key decision cell: one key, eight workers, 1 KiB, four total attempts, full jitter using the same seeded uniform distribution from zero to 1, 2 and 4 ms on successive retries. For contention calibration use completed logical outcomes within deadline as the 99% criterion, record control goodput and compare goodput at that fixed offered rate.

The primary metric is p99 among successful logical updates from scheduled arrival to confirmation. Record all-outcome latency separately. Compare ten matched candidate/control pairs using the median paired ratio and the interval from the second to ninth order statistic. Require primary upper p99 ratio ≤0.90, hot-key upper successful p99 ratio ≤1.05, and lower successful-throughput ratio ≥0.95 in both cells. Require zero unknown outcomes and at most 1% deadline misses or unsent requests combined in every arm of both decision cells. Require at least 1,000 successes per evaluated p99; if any cell falls short rerun both arms with the same longer window. Report inconclusive intervals and defer adoption. Compare retained handles independently and publish the workload share benefiting from the fresh-read comparison before extrapolating savings. [Initial independent review](../evidence/2026_11_20_single_key_mvcc_cas_review.md)

## Initial implementation scope

The first release targets ordinary byte-range keys on the protected group that replicates the authoritative route catalog. Other data groups can use ordinary transactions. Extending version CAS to them requires ownership and fence evidence ordered in each group's own log. Production uses the sharded coordinator even for a single data group. The legacy coordinator lacks authoritative route history and rejects CAS before proposal. A forwarded CAS uses a dedicated internal RPC. A peer running an older binary rejects the method before it can append the operation in the legacy format. The new Raft frame also identifies the operation during replay.

Start an eligible protected runtime with `--commitTSFence` and `--versionCAS`. Before serving the first token or admitting the first CAS, the group must have applied the commit timestamp fence. The leader also proposes a durable marker requiring imports and promotion to preserve the bytes, expiry and deletion state of existing CAS-visible version heads. Concurrent first users share activation. Once active, a matching historical import is idempotent and a conflicting import is refused. An external snapshot rewind makes the restored runtime ineligible for CAS.

Versioned reads and CAS initially require an active range with ordinary byte-key routing and no migration ownership evidence or migration write floor. A range that moved away and back can still carry that evidence. The API returns a capability or routing error for these ranges. This restriction allows old groups to replay their historical migration commands while the first rollout protects the identity of every token it issues.

The catalog watcher helps ingress locate the group. The authoritative routing decision must be reproducible from the data group's replicated state at the CAS entry. A replica that has applied the same log prefix must reach the same verdict even when its watcher is behind, ahead, or has evicted the observed route version. A same-owner split may preserve eligibility. Losing the key or fencing its route must prevent a stale replacement. Replay of a durable index preserves the original effects.

Bounded migration cleanup can physically remove a visible head and expose its predecessor, including a token already consumed by CAS. Ownership exclusion alone does not fix this: replicas may have compacted different predecessors, so the same cleanup command can produce different ordinary read results at the same applied index. Validate ownership coverage before any effect, but never use physical deletion as the logical visibility decision.

Committed `0x0d` version-cleanup pages and `0x60` exact-cleanup plans retain their physical-only replay semantics; they cannot be reinterpreted as logical retirement. New source retirement uses the distinct `0x67` frame and remains unavailable to production callers until its two-group authority and activation gates are complete. The operator confirmed that no persistent deployment of the earlier #1535 implementation, or older `main` lineage with version-cleanup entries, exists in the target cluster. This is an upgrade precondition, not a general wire-compatibility claim: a different lineage with older physical-cleanup entries needs a verified post-entry snapshot or a separately validated replay path before upgrading.

### Replicated retirement before physical reclamation

Separate logical retirement from physical reclamation. First, commit a logical retirement record for the complete cleanup interval and commit-timestamp ceiling. Bind it to the migration job, source group, ownership generation and capability/configuration evidence. Apply the record atomically with Raft progress before exposing any physical reclamation. The first physical page may share that synced indexed batch: aborting either part aborts both. Replaying the same retirement is idempotent; a different interval or ceiling for the same identity is rejected before effects. A page cursor, deletion count or a local compaction decision cannot establish retirement.

The current implementation stores canonical, strictly decoded `version-retirement/v1` control metadata. Each immutable record contains its identity, job/group/configuration, ownership-lineage digest, physical bounds, ceiling and versioned routing selector. The selector reuses the migration family's exclusions and route projection, including value-dependent families. The store owns visibility enforcement; the KV layer owns selector compilation. A missing compiler rejects affected reads instead of exposing the physical rows. Metadata is limited to 4096 records and 8 MiB; exceeding either bound rejects the entry before data changes. Evidence reclamation is deliberately not automatic.

Once retirement applies, versions in that interval at or below the ceiling are logically absent on every replica, including on historical reads. This is irreversible migration-source retirement, not a user DELETE at a new MVCC timestamp. In-flight snapshots must not observe resurrected predecessors: existing read pins must be drained or fenced before retirement admission. Versions above the ceiling retain their existing semantics. Imported or promoted rows must not resurrect retired versions. Reacquiring ownership requires a new generation and an explicit transition that cannot expose the old generation's rows.

Every read boundary must enforce the retirement rule: ordinary and versioned point reads, latest-version predicates, exists/batch reads, forward and reverse scans, exports and promoted/imported state. Keep the record in durable metadata and in memory/Pebble Raft-entry staging. Snapshot installation, restart, learner catch-up and replay must restore it before serving reads. Never garbage-collect retirement evidence while an older row, snapshot or import can reintroduce a retired version.

Second, reclaim bounded pages of the retired physical versions. Replicas may reclaim different rows or counts because their local compaction histories differ. That local progress must not change replicated logical visibility or become an authoritative replicated completion count. Retain versions above the retirement ceiling. Operational failures during indexed apply halt without exposing partial logical state. Completion requires retirement plus physical-absence evidence from every required member, not a leader-local empty page.

The cleanup response carries the committed retirement ID. Before advancing a completed source bracket, the runner sends `RECLAIM_RETIRED_VERSIONS` to every apply member, including learners, at the exact acknowledged configuration. This operation performs only local physical GC authorized by the existing record; it never changes the Raft applied index. Each page is bounded to 256 rows and a 4 MiB transfer/scan budget. Local cursors and completion caches are disposable and reset on restore/reopen. The runner requires every member's local end-of-interval ACK and revalidates the complete member inventory after probing. A failed local GC, missing record, old server, or changed configuration cannot complete the bracket. The existing source route-removal/read-drain barrier precedes retirement dispatch. Ordered apply also rejects retirement intersecting an online source session unless its sealed, fenced post-cutover proof authorizes the complete interval.

Gate the new record and command on replicated capability support for voters and learners; reject incompatible membership changes and downgrade. Commands ordered before activation retain their legacy replay behavior, but cannot authorize new protected cleanup after activation. The activation gate stays disabled until all read/export paths and recovery paths enforce retirement.

Activation negotiates explicit retirement and row-adoption support in addition to replicated-catalog CAS, including learners. It atomically advances the migration identity marker and protected policy reader floor to version 3. The version-3 policy digest is domain separated from versions 1 and 2, so sessions cannot reuse evidence for a different floor. Recovery validates the floor even when new CAS admission is disabled. Historical version-1/version-2 activation frames retain their original replay behavior. A legacy version-1 marker alone cannot authorize new protected cleanup.

### Returning an unchanged version

Version 3 permits a different live migration job to import old rows into its private staging namespace, never directly into the public key. Foreign row-generation tags are stripped. A closed or identical retired job cannot use this path. Ordinary imports and ordinary/prepared writes still reject retired timestamps. Before promotion, the runner commits and confirms the target's post-cutover, staged OWNER certificate from the root's committed catalog. The FSM uses only replicated evidence: the selected newest proof must match the local and owner group, new job, applied configuration and logical key; its known write floor must exceed every matching retirement ceiling. Missing, stale, NONOWNER or wrong-job evidence refuses the entire page before effects. The source cleanup separately binds its intended group and current job, preventing an old command from retiring a returning owner.

Store `version-adoption/v1` control metadata is a schema byte and a monotonic, group-local 64-bit logical epoch, initially 1. Each new retirement consumes an epoch and records it immutably. Each indexed promotion command consumes one epoch, independently of how many historical rows local compaction retained; replay of an already durable index consumes none. An authorized returning row is stamped with the promotion epoch while retaining its original commit timestamp, value, tombstone and expiry. Counter, rows, staged-row deletion, promotion progress and applied index commit atomically. Counter exhaustion refuses the operation. The counter is not a Raft index and survives same-lineage snapshot recovery even when a log is reconstructed.

The legacy Pebble value header remains nine bytes for unadopted rows. Adoption sets flag bit 3 and appends an eight-byte epoch, making the header 17 bytes. Encryption authenticates the complete header, including an adopted tombstone's empty body. Reads authenticate before using epochs for visibility; unknown/future epochs fail closed. Native row/SST snapshots preserve the raw header; memory streaming snapshots use format V9 with an epoch on each version and the durable counter. V1-V8 remain readable and remain the output format when adoption has not been activated. A reader without floor-3 support must not join, restart or serve an activated group.

A retirement hides only matching rows whose timestamp is at or below its ceiling and whose epoch is at or below its own epoch. A returned row therefore supersedes old retirement evidence without deleting that evidence or minting a new MVCC timestamp. A later retirement gets a higher epoch and hides the returned generation again. Both indexed cleanup and local GC must retain rows adopted after the retirement they are collecting, even if local cursors are lost or an old snapshot is restored. Snapshot restore and reopening reset disposable collection state but never reset the epoch counter. External-lineage restore continues to reject migration/control evidence rather than importing these generations as local authority.

Acceptance requires a two-replica fixture with identical applied logs and different compaction histories: both must return the same value and version before retirement, both must return absence after retirement, and bounded physical collection must not change either result. Repeat across restart, encrypted storage, snapshots, learners, stale imports and ownership return. Model checking must include independent compaction, reachable successful CAS and cleanup actions, and a negative control showing predecessor resurrection under the old physical-only rule. The history checker must reject fabricated value/version provenance and unjustified CAS mismatches, including overlapping and indeterminate operations. Until these gates and final-head review/CI pass, this PR remains draft.

The proposal gate contacts the other configured voters and learners to check capability. For a three-voter group without learners, a live check can add two peer status RPCs per attempt, in parallel. Include these in the production benchmark. A local fixture that replaces this gate can establish public RPC and data-proposal counts, but cannot establish the three-host latency or adoption criteria. Report the cost of activating a newly eligible group separately.

The single-voter smoke run confirmed the predicted public RPC and data-proposal counts. Eight contenders for one version produced one successful update per round. The 100% stale case used one proposal per attempt for apply-only CAS and zero proposals for either fresh-read control. [Recorded contention counters](../evidence/2026_11_20_single_key_mvcc_cas_review.md#local-contention-counters-2026-11-21)

Ordinary reads and writes also need a performance comparison with the flag off. Three short, interleaved local samples showed unchanged allocation counts for ordinary 1PC and reads. Median times for adapter reads backed by Pebble and for 1PC increased, with overlapping ranges in all cells. Repeat on dedicated hosts before enabling the feature. [Ordinary-path measurements](../evidence/2026_11_20_single_key_mvcc_cas_review.md#ordinary-path-measurements)

### V4 transfer admission and snapshot compatibility

V4 identifies the migration protocol, not a new Pebble key encoding.
For fresh activation all voters and learners must approve the same V11
manifest. The indexed preflight and apply check that the new namespaces
are empty before publishing the marker. A committed older activation
retains its signed layout on replay. Neither V9 nor V10 counts as approval
to emit V11; there is no implicit in-place upgrade.

V10 separates page payloads but still charges proofs to shared control
capacity. V11 writes common controls, dedicated migration controls at the
same applied index, then bulk pages (possibly none). PREPARE initializes
the isolated ledger once. Unrelated control writes cannot spend it.
Restore rejects overlapping sections, a mismatched marker or index, and
undercharged records. Native snapshots retain the physical keys and check
the ledger on the pinned view before serialization and again on restore.

## Delivery and verification

1. Implement opt-in transactional Get across memory, Pebble and forwarding. Verify missing and empty values, historical visibility in the underlying reader, expiry, encrypted values and old-server responses. Benchmark ordinary Get for regressions.
2. Add the dedicated RPC and gated replicated predicate. Enable proposal only when the group, including learners and forwarding paths, supports the command. An old frontend returns an unsupported-method error. Prevent incompatible membership changes or binary downgrade while the log may still contain this command. To disable new use, stop admission and drain accepted work.
3. Run model-based single-key histories with puts, deletes, reads and CAS. Cover identical-value rewrites, delete/recreate, TTL at the boundary, concurrent requests in one entry, routing changes, dropped replies, leader loss, WAL replay and snapshot restore. Verify one winner per observed version, durable successful acknowledgments, deterministic mismatch verdicts and absence of effects on rejected attempts.
4. Run the paired benchmarks and publish raw counters, latency distributions, histories and configuration alongside the decision. Decide separately whether a measured rate of stale submissions justifies adding the fenced precheck.

## MemComparable MVCC integration

PR #1636 changes the physical MVCC key format, history planning, and the
FSM/WAL generation installed after a received snapshot. Version CAS remains a
logical-key operation whose token is the authenticated visible version's
original commit timestamp. This PR may be stacked on #1636 without merging it,
but neither implementation may be enabled on a mixed group until the combined
rules below pass on both v1 and v2 stores.

- Assign distinct wire numbers to the retirement and adoption fields and the
  history-hold fields in `proto/internal.proto`. In particular, cleanup
  request 22, cleanup response 6, probe kind 11, probe request 25, and probe
  response 16 currently have conflicting meanings. A reader must never infer
  adoption from a history replica ID or execute reclamation from a differently
  encoded probe. Before renumbering a field that may exist in a durable log,
  establish whether either encoding was persisted and preserve an unambiguous
  decoder for that history. Gate new commands on every voter and learner.
  Record a replicated activation index, drain legacy history-cursor work
  before it, and replay earlier entries under their original rules.
- Resolve the visible row and CAS predicate through the active physical key
  format, using one indexed batch view. Authenticate the value and adoption
  epoch before deciding visibility; apply retirement and expiry to that same
  row. Preserve distinct mismatch, timestamp-order, and operational failures.
  A format-v1 seek must not be used against a format-v2 store. Above the
  activation index, a v1 exact-key lookup must pass prefix-adjacent keys to
  find the target head. In both formats, check the group watermark first, the
  exact predicate second, then the matching head against the start timestamp.
- Combine the replicated history hold and cursor with ownership retirement and
  return. Every apply member must durably prepare the hold and confirm a common
  retention floor before planning. Apply verifies the hold, ownership, logical
  cursor, and required targets or anchors in the pre-update batch view. The
  cleanup entry atomically commits retirement, its epoch, any first physical
  page, cursor, and applied index. Promotion atomically commits adopted rows,
  their epoch, history progress, and applied index, including empty pages. A delayed local
  sweep must not remove a returned generation; replay of an already durable
  entry must not consume another epoch. Physical cleanup cannot substitute for
  the interval's logical retirement.
- Select one FSM/WAL generation before startup conversion or received-snapshot
  recovery. Verify the selected snapshot, complete committed suffix, full
  HardState including term and vote, and the uncommitted WAL tail through its
  physical end. Bind policy, format, and configuration to that generation
  before admitting traffic.
  A matching applied index alone is not a provenance proof. Preserve the old
  generation and reject ambiguous recovery without advancing an ACK.
- Capture and restore must use the format pinned by the Pebble view, including
  metadata keys, SST magic and checksum, encrypted adopted headers, and the
  durable applied index. Conversion and cross-format restore authenticate each
  source header and body with the old physical key as associated data, then
  reseal under the destination physical key and authorized DEK. This includes
  adopted tombstones with empty bodies, expiry, and epoch. An old writer must
  not emit a v1 stream containing v2 rows or accept a v2 image as v1.
- Snapshot exchange invalidates the prior local reclamation ACK. Keep reads
  blocked until the replicated release and a synced ACK for this FSM generation
  and deletion position both hold. Acquire the read view atomically with that
  permission check so a delayed old-generation ACK cannot authorize reads.

Legacy list metadata introduces a separate route-identity problem. A physical
key can hold base metadata for one route at timestamp 10 and a legacy delta
for another route at timestamp 20. Retiring the delta must not reveal the base
on the source, while a later split of the base route must not export the base
without the absence established at 20. Retaining the delta as a local anchor
alone does not prove that absence to a new owner. The combined migration rule
therefore requires a distinct activation and wire generation:

- Before activation, drain or durably abort affected jobs. Require fresh
  capability acknowledgements from every voter and applying learner, bound to
  group, lineage, stable configuration, logical activation index, attempt,
  complete rule manifest and the nonzero catalog drain fence digest. Check
  the signed digest against the inventory at the durable pre-entry cut, even
  when the job set is empty. A mismatch requires fresh approvals. Matching
  digests alone do not prove the catalog fence remains held: activation must
  stay disabled until the replicated reservation prevents intervening jobs,
  changes of membership and reuse of an earlier attempt. Persist
  the activation index and reader/apply floor. Replay earlier entries with
  their original semantics; reject old affected commands after activation.
  A mixed-version apply set must never interpret one entry under two rules.
- Derive the canonical family, route interval, physical bounds, exclusions,
  private namespace, and reclamation policy from the replicated job and
  ownership proof at both admission and apply. Caller-supplied family flags or
  `NoReclaim` cannot expand that authority. Source cleanup requires a durable
  post-cutover nonowner proof. Private staging cleanup requires committed
  abandonment; promotion requires sealed evidence for every planned bracket.
- Fence writes through the affected handoff and confirm a common history hold
  and retention floor. Export each route's visible history as ordered value,
  delete, or route-scoped absence events at their original timestamps. Include
  the anchor and every transition within the proved interval, even when a
  physical row belongs to another route. Bind bounded pages, logical cursors,
  terminal digest, job, hold, cut, and ownership generation. Use the Raft
  transfer protocol below before target promotion.
- Store absence barriers with a target-local adoption epoch. Point reads,
  scans, version reads, compaction, snapshots, and subsequent exports must
  select the same route-scoped view. Retirement of the alias family is logical
  only; direct cleanup and delayed reclamation have no authority to delete its
  physical anchor. A returning owner adopts the value or barrier at the
  original timestamp with a fresh local epoch.

### Raft transfer protocol

Assume crash faults and authenticated internal participants, not Byzantine
replicas. Keep offline activation approvals and protected transport. Do not
provision per-member transfer keys. A committed Raft entry is not proof
that every voter or learner has applied it, nor that a different group has
committed anything.

1. Fence the child and pin both history holds. Commit the ordered PREPARE
   pair in the catalog, binding the attempt, roster, manifest, retention
   floor and ownership generation. Use its digest as the stable header
   proof. The digest alone is not a credential.
2. Propose one bounded page at a time on the source. Each FSM reconstructs
   the page from retained history and compares the proposed digest before
   advancing the indexed checkpoint. A divergent reconstruction must halt
   that apply, never acknowledge, skip, or silently use leader bytes.
   Wait for durable apply before forwarding. A lost reply retries the
   same sequence and prior cursor. Do not pipeline past the target ACK.
3. The trusted coordinator reads the source checkpoint through an applied
   barrier. Check the exact header, profile, sequence and page digest.
   Submit bytes and the checked evidence to target Raft. Replay must use
   the log and local replicated state, never a live cross-group RPC.
   The target recomputes the digest and stores the private page, directory
   and chain in the same indexed batch before acknowledging.
4. Require matching terminal chains for every scheduled bracket (including
   empty ones), plus the target's verified seal. Read both groups through
   fresh applied barriers. Commit Ready and then the ownership change with
   catalog OCC checks against the frozen decision, job, route and version.
   Never compare log indices across groups. Retain fences through unknown
   results and recover from the committed decision before cleanup.

Until this generation is implemented and activated, reject ambiguous legacy
cleanup, export, and promotion before mutation. This is an availability limit,
not completion of the migration feature. A rolling binary upgrade alone cannot
make already committed entries compatible or repair an anchor deleted earlier.

Integration tests must apply the same indexed log to v1 and v2 replicas and
compare each verdict, visible value and token, retirement/adoption epoch, and
logical cursor after every entry, including leadership transfer between
differently compacted replicas. Cover prefix-adjacent keys,
ABA writes, empty values, TTL, concurrent staged CAS, compaction-divergent
retirement and ownership return, encrypted adopted rows and tombstones, and
crashes around candidate WAL sync, FSM exchange, parent sync, and receipt
publication. Restore surplus history, then deliver a delayed old-generation
reclamation ACK and require reads to remain blocked. Decode mixed-version
fixtures for every conflicting wire field.
The original primary/hot performance gates and final-head review, CI, and
Jepsen stress remain independent requirements; passing #1636 alone does not
establish CAS adoption.
