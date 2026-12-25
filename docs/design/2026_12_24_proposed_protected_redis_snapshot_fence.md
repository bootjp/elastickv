# Protected snapshots for Redis range migration

Status: Proposed
Author: bootjp
Date: 2026-12-24

## Problem

Redis EXEC and LRANGE can read the logical owner and a compatibility group after a range split. They need one snapshot across those groups. A replicated watermark advance closes the boundary for one-phase writes. RAW writes, prefix deletions, and a delayed two-phase PREPARE can still add data below that boundary when the group's commit timestamp fence is inactive.

An isolated two-group Raft reproduction first read a list item at TS 30 and saw `before`. A delayed two-phase transaction then committed at TS 20. The same read at TS 30 returned `after`. Issue details and the review history are in [PR #1691](https://github.com/bootjp/elastickv/pull/1691). The [serializable isolation audit](2026_09_26_partial_serializable_isolation_audit.md) describes the existing one-phase, RAW, and PREPARE fences.

## Initial rollout

Use protected Raft catalog bootstrap and the existing `--commitTSFence` and `--readWatermarkAdvance` rollout gates. Opt in to the prefix-delete fence with `--prefixCommitTSFence` after upgrading every participating voter and learner. Clusters that already use the older flags can upgrade their binaries with the new flag off. Upgraded servers defer multi-group Redis snapshots until all groups participating in the request apply version 2, so plan for temporary unavailability of those operations during rollout. Membership additions and recovery must use a binary that understands version 2 once any group has activated it. Downgrading that group to a binary that only understands version 1 is unsafe. Protected migration RPC authentication and protected catalog bootstrap are separate requirements. A legacy cluster using TLS and a migration token still uses legacy catalog bootstrap.

For each multi-group Redis snapshot, collect the logical and physical read groups through the existing routing path. Check the applied version 2 commit timestamp fence on every participating data group before any advance, including groups whose watermark already covers the requested timestamp. Then advance lagging groups to the maximum authoritative committed timestamp and wait for the advance to apply before issuing the snapshot. Missing groups, unapplied markers, or failed advances defer the request with an error. The dedicated TSO group does not participate in KV fencing.

Use the existing replicated activation marker, activation opcode, and watermark entry. Legacy catalog startup can write outside Raft and may leave replica watermarks different. It remains ineligible for fence activation. A cross-group operation in a legacy cluster can use its existing execution path only where that path already provides its required guarantees. The new post-split snapshot path requires the protected rollout. Single-group Redis operation remains available through its existing entry point.

### Drain in-flight V4 splits before upgrading

Before upgrading to a build that inherits Redis fence retirement floors, pause
new V4 splits, including automatic split submissions. Page through
`Distribution.ListSplitJobs` on the catalog leader and settle every undecided V4
job while its participant runners are available. Let jobs that can finish reach
COMMIT and complete participant publication. For a job that must be canceled,
send `AbandonSplitJob` to the catalog leader. Keep both participant groups
available so their split runners can apply the terminal decision.

A build that already writes V4 capacity records but predates floor inheritance
can persist target PREPARE without recording a nonzero source retirement floor
in the target receipt. After upgrade, retrying PREPARE changes
the request digest and fails against that immutable receipt. If such a job is
still undecided after the upgrade, use the existing migration-controller RPC.
For example, use the verified TLS endpoint of the catalog leader.

```sh
elastickv-split --address "$CATALOG_LEADER" --token-file "$SPLIT_TOKEN_FILE" \
  --abandon-job-id "$JOB_ID"
elastickv-split --address "$CATALOG_LEADER" --token-file "$SPLIT_TOKEN_FILE" \
  --get-job-id "$JOB_ID" --job-json
```

Use `--tls-ca-file` when the cluster uses a private CA. If the ABORT response is
lost, check the job and repeat ABORT for the same ID if the decision is still
uncertain. A committed job needs COMMIT recovery. The RPC rejects ABORT for that
job.

`SPLIT_JOB_PHASE_ABANDONED` confirms the replicated catalog decision. Cleanup
runs asynchronously on the current source and target leaders. Keep their
runners active, check both nodes for `split job runner tick failed`, and allow
recovery to apply the same ABORT on both groups. Each applied participant ABORT
receipt is recorded atomically with cleanup of that job's write or read fence,
history hold, staged state, and capacity. The public job phase reports the
catalog decision. Verify that the affected range serves on the source again.
Use `Distribution.ListRoutes` to get the current route and version because
ABORT can leave two source-owned routes. Select an interior boundary of the
current route and submit a new split to the intended destination. Check that
the new job reaches `SPLIT_JOB_PHASE_DONE` and the destination serves the
moved range before resuming automatic split submissions.

For earlier pre-release formats without the current capacity records, finish
those jobs before upgrading. See [V4 protected cutover](2026_12_19_proposed_v4_protected_cutover.md)
for the older hold and allowance formats.

After ownership cutover, the source and destination Redis listeners can
temporarily see different catalog versions. On protected Redis listeners,
a forwarded list command or EXEC that would need another forwarding hop
returns `ERR route cutover pending` before executing. The normal single-hop
path resumes after catalog convergence. This rejection is distinct from an
indeterminate result after a write attempt.

## Apply and recovery

The fence rejects RAW writes and settled PREPARE entries at or below the group's applied watermark. Keep the existing always-fenced one-phase apply. Establish or reject the PREPARE before a primary decides COMMIT. A secondary with an already decided commit must still complete at its original timestamp, even after the watermark advances. ABORT and lock resolution also remain available.

A read must see a previously applied lock or observe the committed data after lock resolution. In particular, cover the interleaving in which a scan takes its data page, a concurrent COMMIT publishes the version and removes the lock, and the scan then inspects locks. Keep the read view scoped to one group and one page. Reuse the Pebble snapshot reader and the in-memory store's read lock. Capture data and applicable transaction locks before issuing any primary-status RPC or resolution proposal. Keep route bounds, physical page limits, MVCC retention checks, and the existing generation checks in force. Exercise INSERT and DELETE in addition to an overwrite, since a newly inserted key may be absent from the data page.

Prefix deletion uses an explicit version of the existing activation entry. The original `0x2f` entry still enables version 1 and preserves the verdict of prefix deletions in earlier logs. The `0x2f 0x02` entry records version 2 in the same group-local marker. After applying version 2, a `DEL_PREFIX` timestamp at or below the pre-entry watermark returns a write conflict before it records migration readiness writes or tombstones. Prefix deletions in a raw Raft batch share the pre-entry watermark. Reapplying version 1 preserves version 2. The Raft log and snapshot determine the applied version. A local flag controls which activation the leader can propose.

Unsettled PREPARE requires separate readiness. The production rollout requires this evidence check alongside the version 2 marker. Reuse dedicated TSO Phase D to negotiate voter and learner support, close new unproven prepares, and inspect ordinary and staged locks after an applied leader boundary. The zero-floor inspection covers all currently visible legacy locks, regardless of their start timestamp. A positive-floor inspection alone does not cover those locks. Establish the timestamp constraint before primary COMMIT and keep resolution of previously accepted transactions available.

Before any Redis watermark advance, verify the negotiated Phase D record on group zero and matching applied evidence, fence, and unsealed release floors on each participating data group. A new or restored participating group must satisfy the same checks. Keep lock scans in the existing transition or recovery worker. A worker checks the controls, establishes an authoritative read index through the existing leader path, waits for local application, and scans the local Pebble replica in bounded slices. The proof identifies the TSO and data store recovery generations, the term and configuration, and the protected admission generation. Restore or authority changes discard partial and completed evidence. A read request records the proof before advancing any watermark and checks the same authority through timestamp binding and use. The request path reads only bounded control records and the in-memory proof.

Both migration promotion paths must preserve the drain. Inspect staged locks before ordinary locks so a visible lock promoted between scans remains observable. On version 2 groups, the zero-floor inspection checks historical staged locks before ordinary locks. It reuses the bounded version export and continues across tombstones and empty pages. A historical unproven lock blocks the drain even while a tombstone hides it from visible scans. For legacy staged target ownership on version 2, defer terminal requests until the existing promotion cursor reports completion. The split runner promotes and advances that cursor independently of target transaction resolution. This keeps a pending COMMIT from seeing an intent and lock on opposite sides of promotion. After completion, resolve against ordinary artifacts because exact promotion can leave older staged versions below its history floor. Preserve source drain and retry already decided COMMIT at its original timestamp. Revalidate releases written before these checks before they authorize protected snapshots.

## Acceptance

1. Use two real Raft data groups to show a delayed PREPARE at TS 20 cannot change an item read at snapshot TS 30 once both groups have applied the existing fence. Exercise RAW PUT, DELETE, and DEL_PREFIX at the same boundary.
2. Keep a negative control with watermark advance alone. An unapplied or version 1 marker on one target group must prevent the protected Redis snapshot from being issued.
3. Commit a transaction on its primary, advance the secondary watermark, then recover the secondary. Verify the original timestamp, the final value, and idempotent replay.
4. Exercise snapshot installation and WAL replay across activation, including an earlier PREPARE and a later COMMIT. Verify the scan and lock-resolution race with an explicit synchronization point. Verify version 1 to version 2 at an unchanged watermark, after reopening the store, and with a subsequent version 1 entry.
5. Complete a split through the protected runtime with real RPC and Raft. Check preexisting and new lists, TTL and ordering, concurrent EXEC, destination leadership change, and recovery. Run protected Redis Jepsen for both ranges. Verify rejection of legacy GC, retention of destination markers and preservation of the inherited conflict floor after recovery. [Physical reclamation](2026_12_25_proposed_protected_redis_fence_reclamation.md) requires a separate protected protocol.
6. Preserve coverage of the legacy split runtime. The protected fixture must independently establish protected bootstrap and both applied fences. Legacy migration success with TLS alone provides evidence only for the legacy runtime. Test physical compatibility reads separately from OCC read dependencies. Confirm that a V4 Redis EXEC dispatches a supported generation-backed one-phase operation without dropping read keys. A transaction requiring cross-group PREPARE on a promoted generation remains outside the initial release.

## Implementation order

Start with a two-group Raft regression for marker absence and the delayed PREPARE. Reuse the current marker read and watermark receipt for snapshot admission. Verify V4 EXEC dispatch, scan/COMMIT ordering, and replay compatibility before enabling the protected production path. Collect each page of data and transaction locks from one store read view, release the view, then resolve the observed locks. Preserve the page cursor and report a retryable lock error if the lock budget is exceeded. Keep the existing legacy acceptance and its retained-range Jepsen evidence separate from the protected acceptance.

## Evidence so far

The two-group Raft marker regression was red before admission checked the markers. Missing the fence on a current group, a lagging group, or a group with an equal watermark all previously allowed the snapshot. The regression now checks that all three requests fail before any advance. With both markers active, the delayed PREPARE and late RAW PUT and DELETE are rejected. A previously decided secondary COMMIT still recovers at its original timestamp.

A two-group Raft regression forced a decided COMMIT to apply between the data page and lock scan. The old forward leader scan returned stale data. Ordinary forward and reverse MVCC scans, including route-filtered pages, now collect data and locks from one read view, close the view, and resolve the captured locks. The route-filtered regression exercises an insert committed while scanning an empty data page in each direction. The overwrite, insert, and delete cases pass. A fenced group rejects an ordinary forward page when the store does not expose the read view. The same capability check does not prevent an ordinary legacy read before fence activation. The forward and reverse keys-only paths also capture locks in the same view. The forward keys-only regression reproduces a missed insert when the data page is empty, then verifies that the insert is returned after the fix. Ordinary physical-budget scans use the same view while keeping the storage work limit and its truncation flag. The Redis list item regression verifies that resolved rows are in scan order and stay within the visible row limit. Staged leader pages read both namespaces, candidate versions and ordinary locks from one view. An insert committed between the live page and the lock probe previously disappeared. The staged regression also covers replacement and deletion in both directions. Promoted generation writes are single-phase. The restored generation test rejects delayed PREPARE and COMMIT against the promoted range.

The protected runtime test seeds a list through a real Redis listener and drives the production split RPC through ownership cutover between distinct data-group leaders. It verifies list order and TTL, creates a new list through EXEC, and runs concurrent appends. The destination has three voters. The test stops its current leader after a snapshot includes the migrated list writes, waits for a new leader in a higher term, and executes another append against the new leader. It verifies the item in the destination generation, reopens the former leader, and reads the list through its Redis listener after prepare-drain revalidation. The protected Jepsen workload checks successful EXEC writes in both the retained and moved ranges. The protected runtime retains the physical destination fence. Legacy reclamation is disabled for this topology.

The fixture also begins with a Redis fence physically retired by the legacy Raft worker before protected bootstrap. For the upgrade case, the target Raft group first applies the old PREPARE format without the source's retirement floor and receives a sealed bracket. The new PREPARE is rejected, and the operator RPC records ABORT. Both participant runners remove the job's PREPARE records, history holds, staging, and allowances. The test verifies removal of a source export checkpoint and the corresponding target generation reservation. The destination floor remains unchanged. The source serves the original list again. A fresh job carries the retirement floor after an authenticated capability check of the current voters and learners. Ownership COMMIT installs the floor in the same Raft entry as publication, and the reopened target retains it. The routed conflict timestamp includes the inherited floor. An exact-version lookup still reports the retired fence absent. This verifies floor inheritance from an existing deployment.

A new-list EXEC initially failed while checking missing hash metadata. The logical owner had a promoted generation, but point lookup retried against the former owner when there was no version to return. A verified, exact generation miss now stops that fallback only when the committed export covers the physical key and names the actual fallback group as its source. A third group's legacy rows are outside that export and keep the existing lookup behavior. A destination follower can use its local sealed generation only after applying the leader's read boundary.

A separate probe showed that a `DEL_PREFIX` at timestamp 20 can remove a value from snapshot 30 despite the original marker. Astra reviewed the versioned activation and recommended reusing the same durable key, checking the prefix timestamp before migration tracking, and keeping PREPARE evidence readiness independent. Reusing the existing marker also preserves the migration manifest's group-local key exclusions. A Pebble regression checks a version 1 to version 2 upgrade at the same watermark and reopens the store. The two-group Raft regression rejects a stale prefix deletion and refuses issuance when either group only has version 1. The protected split fixture upgrades both groups through the server activation worker and verifies the applied markers after restart.

## Follow-up

Prefer a separately verified migration from existing legacy deployments to protected bootstrap. A legacy-wide snapshot fence would require deterministic activation despite catalog startup writes, plus a rollout for existing in-flight transactions. Consider that work separately if continued legacy support requires it. Dynamic decision retirement and migration of already promoted V4 ranges are separate designs.
