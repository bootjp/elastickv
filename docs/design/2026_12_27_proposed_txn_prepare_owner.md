# Bind the first PREPARE to the owner of a cross-shard transaction

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

Two coordinators can submit different writes from the same snapshot with the
same primary key. In #1383 the legacy PREPARE path has no durable commit
timestamp, and the evidence path only distinguishes attempts with different
commit timestamps. A local reservation disappears on restart. Overwriting
a live intent or letting a losing coordinator abort it is unsafe.

## Decisions

Use the existing pair (physical primary, start timestamp) as a **single
decision slot**. The first successful primary PREPARE owns it. Give each
new cross-shard dispatch a fresh random 128-bit nonce. Compute its
owner as the SHA-256 digest of a versioned commitment to the nonce,
primary group and ordered set of participant projections. Keep this owner
on the plan and every PREPARE, COMMIT and ABORT, including forwarding,
cleanup and retries of an individual phase. A new dispatch is a different
attempt even if the values and timestamps match. Keep the caller's read
timestamp and the leader's commit timestamp unchanged. The one-phase
receipt ID and the private two-group manifest have separate meanings.

Prepare the group containing the actual primary mutation first. Reject
a missing primary before any proposal. Visit other groups in stable
order. A coordinator that lost the primary race has no prepared groups
to clean up. Only a confirmed primary admission allows it to start
secondary PREPAREs. No caller-supplied observation of the primary can
admit a transaction. This is the ordinary coordinator path in the
existing trusted peer model.

### Immutable participant projections

Determine the primary group once and use it in all phases. Before the
first proposal, freeze every group's prepare request, including the
evidence choice. Encode a manifest as a fixed-size nonce, the primary
group ID, then strictly increasing pairs of group ID and SHA-256 digest.
Each digest covers the group's deterministic protobuf PREPARE with
original V1 or V3 metadata, including the primary, start and commit
timestamps, evidence, TTL, ordered writes, read keys, bypass keys and
observed route. Zero only the leader's admission floor. Reject unknown
fields, unsupported bindings and malformed combinations. Domain-separate
the digest of this manifest from projection digests.

Carry that manifest on each PREPARE. Reconstruct and check the local
projection at admission and at apply for the actual group ID. Require a
nonzero owner equal to the manifest digest and the primary mutation on
exactly the named primary group. This also rejects a secondary retry
that replaces its entire key set, even if no old lock is read. The
trusted coordinator constructs the whole manifest once. An unrelated
attempt that constructs a different manifest cannot pass the existing
primary lock. The frame size limit bounds each manifest and request.
Check sizes before the first proposal. Group count adds 40 bytes per
group to each PREPARE. Terminal commands carry the 32-byte owner only.

### Durable state and replay

Use an explicit V6 metadata envelope (V1–V5 keep their old meanings).
Carry the owner separately from the optional durable PREPARE timestamp.
Use a versioned, canonical single-request Raft frame with an invalid
legacy protobuf opcode for all three phases. Decode and validate the
phase, owner, actual mutation keys, exact lengths, timestamps and
metadata on admission and apply. No V6 one-phase, raw, CAS, generation
or unframed requests. Forwarding must preserve the metadata. Rejection
or ambiguity must never fall back to a legacy PREPARE.

Keep physical lock, intent, decision and rollback keys and intent
payloads unchanged. A V2 lock appends the 32-byte owner. Derive one absolute expiry
from the physical component of the plan's chosen HLC commit timestamp
plus the bounded lock TTL, saturating on overflow. This deterministic
lease deadline is not a new persistence timestamp or proof. Do not
consult replica clocks on V6 apply. A stale input may shorten the
lease and cause an abort, never authorize a commit. Persist the lock
and intent atomically. A prepared lock blocks
another owner, including an untagged request, even if the value, snapshot
and proposed commit timestamp match. An exact replay of an intact
projection returns success without rewriting intents or extending the
deadline. Reject partial, altered or inconsistent replays. Use a
deterministic conflict verdict for a losing primary.

A V2 primary commit or rollback value records the owner. A primary
slot with a decision cannot be allocated again. The existing decision
retirement floor still blocks creation after GC. Only an exact owner
may resolve a lock or rely on a prior decision. Validate before making
any changes, including per-key cleanups and a rollback where a primary
lock has disappeared. Preserve the existing commit timestamp proof
when enabled. Legacy locks and decisions can finish through the old
terminal path. Reject cross-format resolution. An expired secondary's
resolver must verify the matching primary decision or establish the
primary rollback before cleaning up. An unavailable or inconsistent
decision leaves it pending. This applies to foreground, background,
scan and backup resolution, migration and cleanup. Verify versioned
records in the backup audit and keep group-local evidence readers able
to report the committed timestamp.

For each owned phase, a successful response must carry a positive
Raft commit index. An empty response leaves the phase unconfirmed.
A primary PREPARE or COMMIT without an index cannot advance the
coordinator to the secondary phase. Strict callers require an indexed
secondary commit as well. The existing best-effort path can return
the confirmed primary decision while resolution completes.

Coordinator cleanup sends an owner-matched primary ABORT first. Only
a positive primary rollback acknowledgement permits secondary ABORT.
On a lost rollback reply or failed primary cleanup, stop and retain
the reservation. A committed verdict is not a rollback receipt.
Preserve pending locks and let the resolver finish the commit from
the durable decision. Do not report a false definitive failure when
a competing commit may have won. Keep the version, nonzero owner,
exact length and commit timestamp checks consistent in the storage
GC selector, backup audit and runtime decoders. A malformed record
cannot justify cleanup or retirement.

After an uncertain PREPARE, failed cleanup or lost primary COMMIT reply
retain the existing process-local guard. Across a restart, the applied
lock or terminal record is authoritative. If a delayed PREPARE has not
yet applied, Raft order chooses the first successful owner. No two
owners can have a successful primary PREPARE. A new snapshot has its
own slot and observes ordinary OCC and outstanding locks. Delayed
requests cannot overwrite it. No local timeout or process restart is
proof of a terminal decision.

### Upgrade and recovery

Build on the per-group Raft directory and transport barrier in the
item-receipt change. Add an independent required mode for 2PC owners,
`ELASTICKV_2PC_OWNERS=1`. The default remains off. Preserve the
existing unextended and receipt-only marker and wire bytes. Canonical
combinations of the two features have distinct disk suffixes and
incompatible group-bound Raft wire versions, including snapshots,
removal and protected traffic. A node cannot lose a required feature
by clearing an option. Existing intent and MVCC marker updates
preserve the feature set. A peer on old media cannot join this wire.

Upgrade all binaries with the option off. Stop write ingress and
drain outstanding legacy transactions, including secondary-first
requests, before changing any group. Verify every participant, voter
and learner and keep a pre-cut backup. This is a coordinated,
irreversible transition. Do not mix writer modes across groups.
The dedicated timestamp group keeps its protocol. Do not enable a
private two-group pilot or migrate in the middle of the cut.

The leader uses the existing configuration-fenced activation pattern.
Commit a separate owner-format marker after V4 readiness and probes
proving the group, member and required mode of every apply member.
No user request performs peer probes. Check the native configuration
at append, including forwarded requests. Refuse old PREPAREs on the
required wire, even during enrollment. A new configuration requires
recertification before new PREPAREs. Keep resolution of existing
owners possible on a compatible quorum. Legacy log prefixes replay
with their original semantics. Interpret replicated data using only
the preceding durable marker. Verify marker group and required mode
on recovery, including snapshots and encrypted logs.

## Validation

1. Reproduce conflicting dispatches from independent coordinators with
   the primary sorting last. Vary evidence, same or different commit
   timestamps, and identical or different values. Require the first
   intent to survive, no foreign cleanup and no mixed commit.
2. Lose a PREPARE reply, fail cleanup, restart the coordinator and
   replay both exact and changed requests. Exercise rejection, commit,
   rollback, expiry, retired slots, multi-key batches and fresh snapshots.
   Replace an entire secondary projection, delay initial apply on a
   second replica and compare exact lock bytes. Lose the primary abort
   reply and race primary commit against cleanup. Exercise mixed V1/V2
   decision GC and retry below the retirement floor.
3. Exercise old records, malformed frames, mixed enrollment, leadership
   change, restart, snapshot recovery, membership and storage checks.
   Measure the lock overhead and the uncontended path. No extra
   per-transaction Raft round trip is intended.
4. Run focused race tests, lint, the Jepsen unit suite and live
   multi-group work with pauses and transfers in required mode.
   Keep the ordinary full stress matrix as a separate compatibility
   check. Do not infer that the default matrix exercised the opt-in.
