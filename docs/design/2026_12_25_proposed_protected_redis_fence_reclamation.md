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
