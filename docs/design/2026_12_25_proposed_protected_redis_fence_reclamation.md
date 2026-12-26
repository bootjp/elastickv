# Physical reclamation of protected Redis conflict fences

Status: Proposed
Author: bootjp
Date: 2026-12-25

## Scope and current behavior

[Protected Redis snapshots](2026_12_24_proposed_protected_redis_snapshot_fence.md)
retain destination fence history and inherit the prior owner's conflict floor.
The legacy worker does not start in a protected domain. The guarded FSM
rejects legacy GC admission. Neither setting the legacy environment flag
nor applying a split receipt should authorize new deletions.

## Proposed protocol

1. Negotiate a distinct capability with all voters and learners. Bind every
   retirement proposal to the active catalog cut, target incarnation, owner
   generation and exact marked version. Reject stale ownership or active
   transfers, unresolved decisions, migration holds and relevant backup pins.
2. Revalidate the marker and its timestamp at apply. Replicate a monotone
   conflict floor, a bounded cursor and the retirement evidence atomically.
   An ambiguous retry must return the prior outcome without affecting a
   replacement version. Keep the floor in snapshots and subsequent exports.
3. Permit local deletion only of a certified version below all applicable
   retention and backup boundaries. Recheck the generation and exact version
   before deletion. Resume from durable evidence after restart. Unknown
   capability, incomplete evidence or a changed owner stops reclamation.

## Acceptance and rollback

Use a protected three-replica destination with a dedicated Phase D TSO.
Run Jepsen against both ranges and check the exact physical version on
each destination replica before retirement and after collection. Verify
that replacement versions survive, stale writers still conflict and pins
prevent collection. Exercise leader changes, replay, snapshot restoration,
and interrupted transfer. Legacy GC metrics cannot establish these results.
Disable proposals and collection on rollback while preserving all replicated
floors and certificates. A compatible reader is required before rollout.

## Implementation boundaries

The first scope is marked live versions written above a committed V4 target
generation's write floor. Imported rows belong to the sealed generation.
The catalog RPC and guarded Raft apply both reject promoted routes as sources
of another split. Revisit that invariant before enabling promoted-source
export. Each retirement verifies the exact committed target and the applied
owner generation. The existing group OCC floor also records the newly
retired timestamp.

Replica-local deletion may expose an older physical row on only one replica.
Keep the last retired timestamp for each fence key in replicated metadata so
that all replicas still reach the same retirement verdict. The protected
tombstone identifies the ownership cut and exact encoded version. Physical
reclamation verifies that certificate, the applied floor, local committed
retention and current ownership while holding the maintenance and apply
locks. The local timestamp tracker excludes new pins during deletion.

The term-fenced worker reads applied progress before advancing to the next
sequence. The previous result is then acknowledged and remains replayable
for up to 64 subsequent batches. Older requests fail without changing the
floor or a marker. Physical reclamation depends on the replicated version
certificate and per-key timestamp, so it remains possible after a receipt
ages out.

Set `ELASTICKV_PROTECTED_REDIS_FENCE_GC=true` on protected data peers to
enable both phases after all voters and learners have upgraded. The default
is disabled. To stop new proposals and local deletion, remove the setting
and restart the peers. Keep a reader that understands committed retirement
entries, certificates and conflict floors throughout rollback.

Raft apply rejects active replicated backup pins. Legacy logical backups omit
Redis conflict markers. Local pins block new maintenance at the worker and
are held stable until physical deletion commits, including pins that arrived
after logical retirement.
