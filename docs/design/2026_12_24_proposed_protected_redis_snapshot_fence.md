# Protected snapshots for Redis range migration

Status: Proposed
Author: bootjp
Date: 2026-12-24

## Problem

Redis EXEC and LRANGE can read the logical owner and a compatibility group after a range split. They need one snapshot across those groups. A replicated watermark advance closes the boundary for one-phase writes. RAW and a delayed two-phase PREPARE can still add data below that boundary when the group's commit timestamp fence is inactive.

An isolated two-group Raft reproduction first read a list item at TS 30 and saw `before`. A delayed two-phase transaction then committed at TS 20. The same read at TS 30 returned `after`. Issue details and the review history are in [PR #1691](https://github.com/bootjp/elastickv/pull/1691). The [serializable isolation audit](2026_09_26_partial_serializable_isolation_audit.md) describes the existing one-phase, RAW, and PREPARE fences.

## Initial rollout

Use protected Raft catalog bootstrap and the existing `--commitTSFence` and `--readWatermarkAdvance` rollout gates. Every member must understand the existing Raft entries before activation. Protected migration RPC authentication and protected catalog bootstrap are separate requirements. A legacy cluster using TLS and a migration token still uses legacy catalog bootstrap.

For each multi-group Redis snapshot, collect the logical and physical read groups through the existing routing path. Check the applied commit timestamp fence on every data group before any advance, including groups whose watermark already covers the requested timestamp. Then advance lagging groups to the maximum authoritative committed timestamp and wait for the advance to apply before issuing the snapshot. Missing groups, unapplied markers, or failed advances defer the request with an error. The dedicated TSO group does not participate in KV fencing.

Use the existing replicated activation marker and watermark entry. Legacy catalog startup can write outside Raft and may leave replica watermarks different. It remains ineligible for fence activation. A cross-group operation in a legacy cluster can use its existing execution path only where that path already provides its required guarantees. The new post-split snapshot path requires the protected rollout. Single-group Redis operation remains available through its existing entry point.

## Apply and recovery

The fence rejects RAW writes and settled PREPARE entries at or below the group's applied watermark. Keep the existing always-fenced one-phase apply. Establish or reject the PREPARE before a primary decides COMMIT. A secondary with an already decided commit must still complete at its original timestamp, even after the watermark advances. ABORT and lock resolution also remain available.

A read must see a previously applied lock or observe the committed data after lock resolution. In particular, cover the interleaving in which a scan takes its data page, a concurrent COMMIT publishes the version and removes the lock, and the scan then inspects locks. Keep the read view scoped to one group and one page. Reuse the Pebble snapshot reader and the in-memory store's read lock. Capture data and applicable transaction locks before issuing any primary-status RPC or resolution proposal. Keep route bounds, physical page limits, MVCC retention checks, and the existing generation checks in force. Exercise INSERT and DELETE in addition to an overwrite, since a newly inserted key may be absent from the data page.

Audit remaining paths that can write below the watermark, including `DEL_PREFIX` used by Redis flush and PREPARE without a settled commit timestamp. Protect or reject those operations when they overlap the supported snapshot before enabling production use. For prefix deletion, leader timestamp allocation alone leaves a window between allocation and Raft apply. Close that window at an admission boundary that preserves replay of older entries. For an unsettled PREPARE, establish the timestamp constraint before primary COMMIT, because enforcing it only at secondary COMMIT could strand a decided transaction.

The durable marker determines verdicts on replay. Preserve the existing semantics of both Raft entries. Any new write rejection must be distinguishable from historic entries during replay, using an existing compatibility mechanism where available. Preserve PREPARE and COMMIT accepted before activation. Replay subsequent entries using the marker restored from the snapshot or applied from the WAL. An upgrade or restart must preserve pending outcomes and the fence boundary.

## Acceptance

1. Use two real Raft data groups to show a delayed PREPARE at TS 20 cannot change an item read at snapshot TS 30 once both groups have applied the existing fence. Exercise RAW PUT and DELETE at the same boundary.
2. Keep a negative control with watermark advance alone. An unapplied marker on one target group must prevent the protected Redis snapshot from being issued.
3. Commit a transaction on its primary, advance the secondary watermark, then recover the secondary. Verify the original timestamp, the final value, and idempotent replay.
4. Exercise snapshot installation and WAL replay across activation, including an earlier PREPARE and a later COMMIT. Verify the scan and lock-resolution race with an explicit synchronization point.
5. Complete a split through the protected runtime with real RPC and Raft. Check preexisting and new lists, TTL and ordering, concurrent EXEC, destination leadership change, and recovery. Run Redis fence GC Jepsen for both ranges and verify physical reclamation on the destination.
6. Preserve coverage of the legacy split runtime. The protected fixture must independently establish protected bootstrap and both applied fences. Legacy migration success with TLS alone provides evidence only for the legacy runtime. Test physical compatibility reads separately from OCC read dependencies. Confirm that a V4 Redis EXEC dispatches a supported generation-backed one-phase operation without dropping read keys. A transaction requiring cross-group PREPARE on a promoted generation remains outside the initial release.

## Implementation order

Start with a two-group Raft regression for marker absence and the delayed PREPARE. Reuse the current marker read and watermark receipt for snapshot admission. Verify V4 EXEC dispatch, scan/COMMIT ordering, and replay compatibility before enabling the protected production path. Collect each page of data and transaction locks from one store read view, release the view, then resolve the observed locks. Preserve the page cursor and report a retryable lock error if the lock budget is exceeded. Keep the existing legacy acceptance and its retained-range Jepsen evidence separate from the protected acceptance.

## Evidence so far

The two-group Raft marker regression was red before admission checked the markers. Missing the fence on a current group, a lagging group, or a group with an equal watermark all previously allowed the snapshot. The regression now checks that all three requests fail before any advance. With both markers active, the delayed PREPARE and late RAW PUT and DELETE are rejected. A previously decided secondary COMMIT still recovers at its original timestamp.

A two-group Raft regression forced a decided COMMIT to apply between the data page and lock scan. The old forward leader scan returned stale data. Ordinary forward and reverse MVCC scans, including route-filtered pages, now collect data and locks from one read view, close the view, and resolve the captured locks. The route-filtered regression exercises an insert committed while scanning an empty data page in each direction. The overwrite, insert, and delete cases pass. A fenced group rejects an ordinary forward page when the store does not expose the read view. The same capability check does not prevent an ordinary legacy read before fence activation. The forward and reverse keys-only paths also capture locks in the same view. The forward keys-only regression reproduces a missed insert when the data page is empty, then verifies that the insert is returned after the fix. Ordinary physical-budget scans use the same view while keeping the storage work limit and its truncation flag. The Redis list item regression verifies that resolved rows are in scan order and stay within the visible row limit. Staged and generation-backed scans still need separate verification.

The protected runtime test seeds a list through a real Redis listener and drives the production split RPC to ownership cutover. It observes the promoted generation at the Redis ingress, reads the migrated list with LRANGE, appends through EXEC, and checks the resulting order and TTL. It also looks up the appended item directly in the destination generation. This test uses one target voter. A separate assertion creates a new list through EXEC, and four concurrent transactions append to a previously absent list. The target also reopens from its Raft snapshot, recovers both applied fences on the Redis ingress, and serves the migrated list again. Leadership transfer to a different target voter and Jepsen still need coverage. The destination's authoritative timestamp floor initially failed at ReadIndex because the call held no admission for that data group. The authoritative read now acquires the existing group-scoped admission, while the startup floor RPC retains its existing control path.

A new-list EXEC initially failed while checking missing hash metadata. The logical owner had a promoted generation, but point lookup retried against the former owner when there was no version to return. A verified, exact generation miss now stops that fallback only when the committed export covers the physical key and names the actual fallback group as its source. A third group's legacy rows are outside that export and keep the existing lookup behavior. A destination follower can use its local sealed generation only after applying the leader's read boundary.

A separate probe showed that a `DEL_PREFIX` at timestamp 20 can remove a value from snapshot 30 despite the existing marker. Astra recommends closing Redis-intersecting prefix deletion at protected proposal admission, using the existing PREPARE evidence activation to prevent new unproven locks, and placing an applied barrier after the proposal restrictions take effect. Drain earlier locks before enabling snapshots. Prefix scopes and activation readiness still need a replay-compatible implementation and verification.

## Follow-up

Prefer a separately verified migration from existing legacy deployments to protected bootstrap. A legacy-wide snapshot fence would require deterministic activation despite catalog startup writes, plus a rollout for existing in-flight transactions. Consider that work separately if continued legacy support requires it. Dynamic decision retirement and migration of already promoted V4 ranges are separate designs.
