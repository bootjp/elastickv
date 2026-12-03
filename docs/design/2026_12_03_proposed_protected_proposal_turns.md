# Protected Data Proposal Turns

Status: Implemented candidate. Review and original performance acceptance pending.

## Observed Failure

The uninstrumented `f91082d4bd` acceptance run failed during primary pair 04's
fresh-control warmup: 294 unknown outcomes out of 7,470 scheduled operations
at 249/s. Four preceding complete pairs do not establish acceptance. The hot
decision cell was not reached. Normal and security reviews, CI and the
fault-injection Jepsen run passed that revision; those results do not override
the performance failure.

A separately hashed diagnostic build retained that run's data and identity.
Restart elected n2 rather than n1. The driver rejected the initial leader
mismatch before workload execution. A gated leadership-transfer request was
also rejected. The diagnostic then used the actual n2 leader, without bypassing
admission. This different placement, fixed rates and profiling exclude the run
from adoption evidence.

The diagnostic primary fresh arm recorded 277 unknown outcomes in 29,880
scheduled operations; its preceding warmup had none. Its first unknown spent
963.16 ms queued before its first send. At that point the background snapshot
export was active on all voters. Leader WAL and FSM means rose from about
1.6/1.4 ms to 2.1/1.7 ms. Snapshot export took 5.27 seconds on the leader, but
the eventual source durability fence took only 4.22 ms. There was no single
five-second owner lock hold established by these measurements.

The subsequent diagnostic hot fresh warmup recorded four unknowns in 5,760
scheduled operations at 192/s. A real leader `fdatasync` took 272.86 ms;
Ready persistence, outstanding ReadIndex completion and new reader admission
overlapped that wait. Before it, the worker-queue p99 had already reached
834 ms. The first unknown waited 952.84 ms before its first attempt and then
performed four attempts within the original one-second logical deadline.

All three diagnostic outbound-drop counters remained zero. WAL lock acquisition
was ordinarily sub-microsecond, so shared WAL mutex contention and outbound
drop amplification do not explain this reproduction. This does not disprove
their involvement in the earlier n1-led failure. The original large sampled
drop count was engine-wide, not a per-n2 counter. The retained diagnostic
traces, profiles and histories are separate from the original failed result.

## Scheduling Change

The synchronous owner currently services a proposal and drains Ready before
receiving the next proposal. Waiting independent writes therefore incur
separate Raft WAL synchronization opportunities even after one disk pause has
accumulated a backlog. A bounded data-proposal turn can amortize that subsequent
work. It cannot remove the first disk pause or guarantee a deadline.

The proposed turn handles the first request immediately and takes additional
already-waiting requests only. There is no fill timer. The synchronous protected
leader must have stable term, leader and configuration, no pending membership
change or snapshot transition, and an explicit FSM classifier for known
data-only payloads. Unknown payloads keep the ordinary one-request path.

Use at most 32 requests and 128 KiB of clear payload per turn. A single larger
valid proposal still runs by itself; the optimization does not impose a new
write-size limit. Ordinary 1PC puts and standalone CAS can be classified without
enabling batching for control, lease, policy, encryption, migration or unknown
future commands. The existing follower-append classifier is not broadened.

Before receiving another proposal, check close, deferred work, priority and
ordinary Step queues, snapshot results and dispatch reports. Capture a ready
read, admin request or tick, including unbuffered rendezvous, for the next owner
turn after Ready. Recovery reads remain separate. A received non-data or
over-budget proposal is likewise retained as one deferred event and handled
singly after Ready, never requeued behind later senders.

On leadership loss, an unissued deferred proposal receives `ErrNotLeader`,
not the ambiguous `ErrLeadershipLost` used for entries already issued. The
deferred slot is the evidence that `handleProposal` and `RawNode.Propose` have
not run for it. No issued write is reclassified as definitely uncommitted.

## Safety Boundaries

Each member calls the existing proposal handler separately with its original
context, payload, digest, ID, term/configuration fences and `WithNative` scope.
One caller's authority is never reused for another. Cancellation or revocation
between members must reject the affected member without authorizing it from an
earlier check. No positive capability result is cached across operations.

Each successful native issue remains one original Raft entry with its own
index and pending result. This is not a transaction merge or a store batch.
The unchanged Ready path persists entries and HardState before dispatch,
applies committed entries in order, performs required synchronous FSM writes,
and only then publishes each result. The original Ready is passed to Advance.
The optimization creates no follower ACK, successful client response or
definitive mismatch. An ambiguous submitted operation remains unknown.

Proposal-turn scheduling is not enabled for the asynchronous storage pipeline
or unprotected engine.
Snapshot pin ownership, source durability fences, restore/shutdown joins and
peer-session receipt checks retain their existing behavior.

### Cancellation Registration

A separate deterministic test reproduced the pre-existing race between caller
cancellation and pending-proposal insertion. The caller can complete cleanup
while the owner is waiting for the engine state lock, before pending insertion.
The shared registration helper now rechecks cancellation under the pending-map
lock and reports whether it registered the waiter. A refused registration ends
`handleProposal` before `RawNode.Propose`; it cannot leave a new pending waiter.
If registration wins first, caller cleanup removes it under that same lock.
Cancellation after issue still does not prove that a write failed.

This small shared fix also applies to the pipeline's existing single-proposal
handler. Its caller-owned proposal permit is released by the unchanged caller
return path; no new unstable work is created on refused registration. The
registration helper's production caller, pipeline wrapper and direct test
callers were audited. Tests retain the no-input-payload retention and original
ID/digest receipt-matching contracts.

## Formal Mapping

`lean/ProposalTurns.lean` is checked with Lean 4.24.0 and warnings as errors.

| Go boundary | Model and theorem |
| --- | --- |
| Separate `handleProposal` / `WithNative` per member | `independent_issue`, `earlier_acceptance_cannot_issue_denied_member` |
| Change only the partition of native issues before Ready | `partition_preserves_entries`, for identical per-invocation observations |
| Nonblocking polls, count and byte limits | `extras_bounds`, `turn_bounds` |
| Actual grouped WAL completion, then commit/apply/publication | `grouped_wal_covers`, `step_safe`, `reachable_safe`, `two_members_one_save` |
| Original pending receipt and current result validation | `success_requires_original_durable_prefix`, `denied_cannot_consume` |

The model does not assume that different schedules observe identical authority.
It proves partition equivalence only for fixed per-member observations. Context
and digest are provenance in the model, not additional Raft-envelope fields.
The successful-return boundary requires the original slot, durable WAL prefix,
completed synchronous FSM work, published result and current validation. A
later revocation prevents a new consumption; it does not withdraw an earlier
valid response.

The proof assumes a stable Raft history, faithful polling and payload
classification, correct admission and quorum evidence, immutable bytes,
correct hashes and waiter matching, and truthful WAL/FSM synchronization.
There are no custom axioms or admitted proofs. Go races, concrete pending-map
locking, peer transport, device durability, scheduling and performance require
the separate runtime tests; they do not follow from this abstract model.

## Verification And Adoption

Require a deterministic regression demonstrating fewer Ready/WAL boundaries
for independently admitted waiting data proposals, without completing any
caller before required persistence and application. Test independent revocation,
denial and cancellation; original payload/index matching; count/byte bounds;
control and oversize fallback; close, recovery, priority and unbuffered events;
role, term and configuration transitions; and unchanged async/legacy behavior.

Audit all callers of any altered handler or classifier. Formal statements must
model independent authorization, ordered issue, durable-prefix coverage and
result validation explicitly; they do not establish Go synchronization,
storage-device behavior, liveness or latency by themselves.

After implementation, require signed commits, latest-HEAD normal and security
review, CI and durability regressions. Re-run the original independently
calibrated primary and hot cells on fresh identities, ten alternating matched
pairs, unchanged workload, one-second scheduled deadline and numeric gates.
Do not select a favorable repeat of an unchanged failed candidate. Every failure
remains a failure, and diagnostic-only runs never establish adoption.
