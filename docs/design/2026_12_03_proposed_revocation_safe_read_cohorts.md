# Protected ReadIndex dispatch and revocation

Implementation candidate, 2026-12-03 · bootjp · Performance acceptance pending

The synchronous protected owner can issue up to 32 independent reads before draining Ready. When one Ready contains only compatible read heartbeats, dispatch sends the last original heartbeat to each destination. Two identifiers explain why this works. The application's `RequestCtx` identifies one caller's result. Raft's heartbeat context identifies how far a voter has acknowledged the ordered sequence of issued reads.

## Issue and completion

In `read_index_batch.go`, the owner handles the first ordinary request immediately and receives additional waiting callers without a fill delay. This includes senders waiting on an unbuffered channel. Before taking another request, it checks close, pending events, priority Step queues and other queued work. It can capture a ready tick or admin request for the event loop. A recovery read received during the turn is deferred for separate handling with its own role and operation checks. These checks occur between calls and the turn has a hard count bound.

Each ordinary caller goes through `handleRead` with its own context, role/admission check, pending ID, and `WithNative` scope. Inside that scope, `Check` authorizes the original operation through `RawNode.ReadIndex(encodeReadContext(req.id))`. A later arrival can join the owner turn because its own issue creates a fresh position when Raft adds it to the safe-read queue. There is no membership to seal. The unprotected branch in the same file has different semantics and can issue one ReadIndex for a pre-registered batch.

On completion, `recordReadIndex` matches the original request ID. A synchronous VerifyLeader waiter can receive its index immediately. A waiter requesting local application retains that target until the applied index reaches it. `submitReadRequest` runs `ValidateResult` with the original caller's context before returning success. Revoking a caller after issue can therefore suppress its success even when Raft publishes its ReadState. A different caller with independent authority still needs its own matching result.

### Cancellation and pipeline ownership

The caller can finish cancellation after the owner's initial context check and before pending-map insertion. `storePendingRead` samples the context again under the same lock that `cancelPendingRead` uses for removal. If cleanup acquired the lock first, registration observes cancellation. If insertion acquired it first, cleanup can remove the entry. A rejected registration stops native issue.

The storage pipeline has separate ownership. `admitPipelineRead` installs a control permit before registration. If registration fails, it deletes the ownership record, releases the permit and returns before ReadIndex. Once issued, caller cancellation alone cannot release the reservation for work still retained by RawNode. The pipeline tracks ReadState publication, native reset and disposal, including separate accounting for pre-current-term-commit work. Its result path also waits for local application.

The pipeline ReadState path updates the target of an existing waiter under one pending-map lock in `recordPipelineReadIndex`. It does not register a missing waiter again or send a second registration error. Cancellation that removes the waiter first cannot be undone by the result update. The registration proof below covers the initial insert/cleanup race; permit retirement remains subject to actual ReadState/reset/disposal ownership.

## Ready-local dispatch rule

In `drainReady` and `applyAndDispatchReady`, protected dispatch follows persistence, committed-entry application, status refresh and successful admission reconciliation. In `sendReadyMessages`, the candidate requires native admission, the protected admission-change hook, a synchronous engine with a live RawNode, current leader role and local leader ID, and clear pending-configuration and snapshot-transition checks.

1. Inspect one Ready. Require at least two messages, nil SoftState, empty HardState and Snapshot under the pinned Raft predicates, empty Entries, CommittedEntries and ReadStates, and false MustSync.
2. Require **every** message to be a pure, explicitly typed MsgHeartbeat from the current leader in its current term. Require an explicit destination and commit. Exclude zero, self and Raft's local append/apply destinations. The context is exactly eight bytes encoding a positive little-endian ordinal. Reject additional populated fields, including explicitly set optional scalars, nested messages and unknown protobuf data.
3. For each destination require identical commit values and nondecreasing ordinals in original order. If any check fails anywhere, dispatch the entire original sequence. Otherwise retain the **last original pointer** per destination and traverse the original sequence to preserve the relative order of the retained messages. If there is nothing to omit, use the original view.
4. Only the outbound view changes. Persistence, ReadStates and Advance retain the original Ready. The selection has no state across Readies, terms or runtime instances. Intentional omission generates neither an acknowledgement nor an unreachable report.

## Why a later response can cover an earlier read

This argument depends on the `go.mod` pin to `go.etcd.io/raft/v3 v3.7.0` and the engine's `ReadOnlySafe` setting. In the pinned `raft.go` and `read_only.go`, the multi-voter leader appends the original request with the committed index at entry into `readOnly`, records its self-vote and broadcasts the latest outstanding ordinal. A follower applies the bounded heartbeat commit and echoes the context. The leader takes the maximum echoed ordinal per responding voter. `quorum.MajorityConfig.CommittedIndex` selects the majority frontier. `JointConfig.CommittedIndex` takes the lower frontier of its two halves, with an empty outgoing half imposing no constraint.

For example, suppose reads A and B occupy positions 6 and 7. Once a voter actually acknowledges 7, an additional ack of 6 from that voter leaves its maximum unchanged. When enough voters cover 7, `maybeAdvance` releases both original requests in order. `responseToReadIndexReq` emits each local ReadState with its own RequestCtx and stored index. A read issued at position 8 still needs quorum coverage through 8. A learner or duplicate vote cannot supply a missing voter majority.

Each surviving payload goes through its own current peer-session Invoke. Inbound Step checks the receipt at enqueue and uses its generation and admission guard at native Step. The heartbeat response must itself reach the leader through the protected path. Losing a transport session generation can deny a send or Step. It does not itself reset Raft's `readOnly` queue or previously accepted votes. A later properly admitted response can cover outstanding positions in that same queue. Omitting an earlier packet grants neither its caller nor a later caller native authority. Borrowing the first caller's action for another read would skip that other caller's issue and binding checks.

The baseline transport already permits packet loss. Withholding an earlier probe can delay completion if the retained probe or its response is lost. On a heartbeat tick, `MsgBeat` broadcasts `readOnly.heartbeatCtx()` again while reads are pending, even with no new issues. Progress depends on ticks, a stable eligible leader and reachable, admitted responses from a quorum. Safety alone gives no timing or progress bound.

## Formal and test evidence

`lean/ReadCohorts.lean` models a fixed readOnly instance with an append-only logical issue history, one maximum per voter, and separate issue, quorum publication and result consumption relations. Lean 4.24.0 checked the file with `lean -DwarningAsError=true lean/ReadCohorts.lean`.

| Claim | Checked theorem |
| --- | --- |
| Dropping a delivered ack cannot create a publishable result. After a dominating response from the same voter, both histories publish exactly the same slots and results, even with intervening responses. | `omissionCannotCreateResult`, `omitDominated`, `sameAcceptedPrefix` |
| Coverage extends to lower ordinals. A missing majority in either required half blocks publication. An old vote map bounded by the preceding history cannot cover a freshly issued slot. | `coveredPrefix`, `missingQuorum`, `lateIssueCannotUseOldPrefix` |
| An authorized issue appends its own request and index. Publication preserves both fields. A different request ID cannot use that result. | `issueAppendsOwnRead`, `issuedResultKeepsContextAndIndex`, `otherCallerCannotUseResult` |
| Revocation blocks use under the affected binding and preserves eligibility under a distinct live binding. Applied reads must reach their own issue-time index. | `revokedCannotConsume`, `independentCanStillConsume`, `appliedReadReachedOwnIndex` |
| Either lock order leaves the individual slot empty after cancellation cleanup and registration have both finished. | `noOrphanAtRegistration` |

The model assumes valid, unique request IDs, nonwrapping ordinals, authentic votes for issued positions, distinct voter IDs per configuration half, and continuity of leader, term, configuration and readOnly instance. It relies on the pinned quorum implementation, truthful binding of handles and receipts to operations, current session authority at message use, and faithful Go mapping of issue, delivery, result validation, context cancellation and lock order. It abstracts over network bytes, scheduling, reset, storage and concrete synchronization. Neither liveness nor performance follows from these theorems.

Go test sources inspected include `TestReadProbeCoalesceCallerResults` (real follower echo, separate caller validation, late issue and local apply), `TestReadProbeCoalesceJointQuorum` (learner, duplicate ack and each missing half), and `TestReadProbeCoalesceTickRetry` (drop the retained probes, issue no new reads, tick and deliver a retry). The dispatch-view and fallback tests check pointers, order, changed commit, regressing ordinal and malformed Ready shapes. The owner-turn tests cover the bound, priority Step, recovery, close and cancellation before registration. These are source checks in this task. The parent is running the Go tests. The tick fixture exercises a specific loss/retry schedule; broader fair-tick, reachable-quorum liveness needs execution evidence.

## Performance decision

The anonymous hot control used 192 scheduled operations/s, a one-second deadline from schedule, up to four attempts and eight workers. Pair 00 recorded zero unknowns and deadline misses. Pair 01 recorded **648 unknowns and 1,580 deadline misses**. The first unknown spent about 842 ms in the worker queue. Pair 00 also recorded more aggregate Status calls than pair 01. The diagnostic fresh control in pair 02, under the same settings, recorded **1,392 unknowns and 3,042 deadline misses**.

The diagnostic's first unknown waited 917.47 ms before its first send. Each of eight worker-local FIFOs receives 24 scheduled operations/s, leaving a sustained service budget of 41.67 ms per operation. An operation may execute four Fresh calls, three refresh reads and three backoffs. Ordinary phase averages therefore cannot be compared directly with the one-second logical-operation deadline.

In the five-second bins before and during the first unknown, the slow follower repeatedly spent about 163 ms in WAL persistence. The leader's aggregate outbound queue reached seconds of delay and recorded drops before client queueing reached the deadline. Leader read-quorum averages subsequently rose from about 2.4 ms to as much as 11.2 ms; its own WAL and FSM averages remained about 0.4 ms and 0.3 ms. The later four-second follower WAL stall and snapshot exports cannot explain the earlier onset by themselves. Dispatch workers are per destination: a slow follower has no direct FIFO dependency on the healthy follower. Shared owner/receipt work and all-member capability checks must be distinguished from that indirect coupling.

These observations support a backlog and retry-amplification hypothesis, not proof that the selected optimization alone removes the failure. The candidate reduces redundant transport only where several original probes coexist in an eligible Ready. Mostly singleton or mixed Readys would limit its benefit. Diagnostic timing and profiling perturb queueing, and three pairs are not acceptance evidence. The performance outcome remains pending under the original independent calibration, ten matched pairs, rate, deadlines and thresholds.

The proposed fast path for sharing or caching Status capability rounds is deferred. A shared positive observation can precede another caller's arrival or survive a remote revocation at the same Raft term and configuration. Reusing it with a current-at-use guarantee would require a new distributed revocation fence. This candidate keeps capability checks and native scopes individual.
