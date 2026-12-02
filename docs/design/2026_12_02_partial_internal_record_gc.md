# Internal record garbage collection

ElasticKV can inspect internal records in an offline dry run, reclaim marked Redis conflict fences in a single Raft group, and reclaim commit and rollback records across a fixed set of data groups. Shard migration carries the Redis conflict boundary forward even when the source has already reclaimed the individual fences. The [multi-group design](2026_12_02_proposed_multi_group_internal_record_gc.md) covers GC in sharded deployments and changes to the set of data groups.

One deployment snapshot contained five live Redis keys, about 10 million conflict fences, and about 1.77 million commit and rollback records. Delayed requests can still depend on these records after the user key has disappeared. GC therefore needs evidence that every consumer can finish or safely reject the old request. [Issue #1590](https://github.com/bootjp/elastickv/issues/1590)

## Consumers and proof requirements

| Records | Consumers | Reclamation requirement |
| --- | --- | --- |
| `!txn\|lock\|` and `!txn\|int\|` | Transaction recovery. Locks are keyed by user key and contain the primary and `StartTS`. Intents contain `StartTS`, an operation, and a value. | Expiration makes a lock eligible for recovery. Preserve orphan intents, mismatched timestamps, and undecodable records. An intent alone cannot identify its primary. |
| `!txn\|cmt\|` and `!txn\|rb\|` | `commitApplyStartTS`, `appendRollbackRecord`, and `primaryTxnRecordedStatus` look up the decision by primary and the eight-byte `StartTS` suffix. | The commit record lets a secondary recover after a lost response. The rollback record rejects delayed commits. The records themselves contain neither the complete participant set nor a proof that every participant resolved. |
| `!redis\|txn-wide-{hash,set,list,zset}\|` | Redis collection updates and deletes advance the fence version. OCC checks compare that version with the transaction's `StartTS`. New fences carry an internal marker. | Retire observations that depend on the version, and compare the planned version with the latest version at apply time. Preserve unmarked fences and concurrent replacements. |

`resolveExpiredLock` uses the original `StartTS` to resolve a secondary with the primary's decision. `backgroundPrimaryTxnStatus` can infer a rollback when it sees neither a decision nor the corresponding primary lock. Removing a commit record while a secondary remains unresolved can therefore undo a committed update. The existing resolver owns lock and intent recovery. GC waits for that recovery, including confirmation that both records are gone for the relevant transaction.

Prepare-capability evidence in `kv/sharded_coordinator_two_group_evidence.go` proves that two participants support PREPARE. Replicated backup pins and floors protect backup timestamps and generations. A GC decision needs additional evidence that resolution has completed and that stale requests cannot recreate a dependency. Normal MVCC compaction deliberately retains the latest version below the retention boundary, including a standalone commit record.

## Offline dry run

`cmd/elastickv-snapshot-decode` reads an immutable FSM snapshot and uses the existing snapshot decoder and latest-version filter before adapter-specific export. It emits JSON with the input path, optional group ID, snapshot index when recoverable from the path, and last commit timestamp, counts and bytes by record family, eligible counts and estimated reclaimable bytes, and reasons for retaining records.

The classifier parses binary keys and reads `StartTS` from the end of decision keys. It counts one latest live record and reports overwritten versions and tombstones separately. The size estimate is the sum of the decoded key and value lengths of the observed version. Physical compression, indexes, older versions, and Raft storage require separate measurement. Malformed input fails the scan, and a truncated scan never reports a successful partial result.

An individual offline snapshot provides no cross-group resolution or retirement proof. This dry run reports zero eligible records and classifies records that require recovery, records with missing participant evidence, fences with an unknown retirement boundary, and malformed records. The acceptance fixture covers all four fence families, historical versions, tombstones, a binary primary key, and an orphan intent.

## Transaction decision GC with a fixed group set

The worker is enabled by default when every process hosts every data-group replica and the fixed group set includes all groups that could have participated in the interval being reclaimed. It checks the durable catalog and retained migration history for evidence of groups outside that set. The group IDs are persisted in Raft and checked at startup. Protected bootstrap and deployments that retired a group outside the configured set are outside this rollout. Set `ELASTICKV_TXN_DECISION_GC=false` to pause the worker. Startup still checks the persisted roster with this setting. Once a roster is stored, restart with the same data-group set. Previously applied admission boundaries remain in force. `ELASTICKV_TXN_DECISION_GC_THROUGH` remains available as an optional HLC ceiling.

1. **Close old PREPARE requests.** The coordinator chooses a cutoff one HLC tick below the minimum of all groups' committed MVCC retention boundaries and last commit timestamps. It waits for a nonzero boundary in every group. After applying the cutoff, each group rejects PREPARE and imports that would make a lock or intent at or below it live in staging. History shadowed by a newer version in the same or an earlier batch can still be transferred. Existing COMMIT and ABORT requests can still resolve.
2. **Drain dependencies.** Each group scans staging, live locks, and live intents in that order. Following a promotion from staging to live in this order prevents missing a moved dependency. Unresolved, orphaned, and malformed records hold the drain. Raft stores the cursor and the applied index at which the drain completes.
3. **Retire the interval.** Each group confirms the replicated drain position of every group before recording its own retirement. The worker starts logical deletion only after every group has recorded retirement. Apply-time guards reject delayed PREPARE, COMMIT, ABORT, and one-phase requests. Decision lookups can report expired history without inferring a commit or rollback.
4. **Reclaim in batches.** A record's `StartTS` and storage version must be at or below the cutoff. The FSM rechecks the exact version and encoding, then writes a retirement tombstone and the next cursor atomically. Active migrations delay logical deletion. The worker postpones retirement and logical deletion while backup pins are active, and the FSM checks replicated backup pins. Each replica checks its own MVCC retention boundary before deleting a certified tombstone with its entire history.

Each worker reads the already-applied Raft receipts from its local replicas. Leaders can change independently and resume from the stored cutoff and cursor. Before a new logical or physical batch, the worker checks the protocol and stable configuration of every member of every group, including learners. Old versions, unanswered probes, pending configuration changes, or a term or configuration change during the check delay the batch. The proposing group also rechecks its configuration at Raft submission. Physical deletion removes only exact tombstones certified by the committed retirement boundaries. Those boundaries remain in force if a remote membership change starts after the final check. When a physical batch reaches its byte budget, the worker resumes at the first deferred key. It reports histories that exceed the per-key budget and retains them intact. A later sweep begins automatically when every group has finished and the minimum retention boundary advances.

The real-Raft test runs two groups with three replicas each. It holds decisions while secondary locks and intents remain, resolves the secondaries after a leadership transfer, and transfers primary leadership between the commit and rollback scans. It checks delayed requests and verifies physical removal, valid new transactions, backup pin behavior, and automatic advancement. It also holds an actual membership change and uses an old-protocol RPC response to verify that both logical and physical GC pause.

In a 2,048-record Pebble trial, the allocated size after compaction and reopen fell from 77,824 B to 24,576 B. SST size fell from 56,066 B to 869 B. The WAL's logical size was 22 B in both arms after reopening. The GC arm temporarily used more WAL and total disk space after the initial compaction.

## Redis conflict fence GC in one Raft group

A group that owns the full keyspace stores the maximum timestamp of any retired fence as a replicated conflict boundary. Conflict validation uses the larger of this boundary and the exact fence version. A write or read-only EXEC based on an older observation conflicts. A retry whose earlier outcome can no longer be established returns an unknown outcome, preventing a duplicate apply.

The worker scans marked fence versions that have reached the ordinary MVCC retention boundary. It compares the proposed version with the latest version at apply time, preventing a delete/recreate or type-change race from reclaiming a replacement. The FSM writes the logical retirement, conflict boundary, cursor, and applied position in one batch. Replica-local physical GC removes the latest retirement tombstone and the preceding versions together. Legacy empty-value fences and versions that predate activation are retained.

The worker is enabled by default in an unprotected single Raft group whose durable catalog assigns it the full keyspace. Set `ELASTICKV_SINGLE_GROUP_REDIS_FENCE_GC=false` to pause it. Before deletion the worker confirms support from all members, including learners, for the current term and configuration. An unsupported or unavailable member or an in-progress configuration change delays the batch. The FSM validates the configuration index at apply time.

Logical backups omit Redis conflict fences. Legacy backup pins keep their normal MVCC retention behavior. Replicated backup pins delay logical deletion. The current default compactor has no path for advancing the replicated retention boundary used by protected bootstrap.

### Migration handoff

An active migration job, staging guard, or online capture pauses new logical fence deletion. At cutover the coordinator reads the source boundary after a leader ReadIndex and requires an explicit report, including when the boundary is zero. The target stores the maximum of its existing boundary and the source boundary together with target readiness and the applied index. It advances its last commit watermark to at least that value.

Before publishing the route change, the coordinator confirms the stored boundary and a matching configuration index on all target apply members, including learners. An old target's ordinary readiness response cannot satisfy this check. The source also rechecks the required boundary when applying its read fence. The target boundary survives promotion, cleanup, and restart, and is forwarded on a later move. It applies to the whole target group, so an older observation can conflict conservatively on an unrelated Redis fence in that group.

The real-Raft migration test runs three nodes and two groups. It physically deletes the source fence before moving the range containing the corresponding logical key. All target replicas observe the boundary and the absence of the physical fence. The target rejects an old one-phase write and an old two-phase PREPARE as conflicts and accepts a fresh transaction.

In the 2,048-fence real-Raft comparison, both arms received the same Pebble reopen, flush, and compaction. Allocated SST size fell from 61,440 B to 4,096 B and total allocated size from 64,094,208 B to 64,036,864 B. Pebble WAL occupied 8,192 B per arm and Raft WAL occupied 64,000,000 B per arm. A separate Pebble trial observed higher WAL usage in the GC arm before reopening.

## Lean safety model

[InternalRecordGC.lean](../../lean/InternalRecordGC.lean) proves the fixed-roster protocol's safety invariants for one transaction identity and one Redis fence at a time. Run the repository's pinned Lean toolchain with `make lean-check`.

| Property | Lean result | Go paths represented |
| --- | --- | --- |
| Recoverable decisions | A live or staged dependency keeps the decision live. Physical removal implies every covered group has drained and retired, the old phases fail admission, and a late lookup returns expired history. Later steps preserve absence for that transaction identity. | `drainTxnDecisionGC`, `retireTxnDecisionGC`, `sweepTxnDecisionGC`, `verifyTxnDecisionAdmission`, and the store's retirement lookup. |
| Retention and configuration | The inclusive cutoff excludes reads at the committed minimum. An old protocol observation, a pending configuration, or a changed term or configuration invalidates a batch witness. When the required witness is absent, no modeled decision deletion or Redis floor advance can occur. | `nextFloor`, `confirmReplicas`, and the proposal configuration fence. |
| Redis OCC and migration | Retirement preserves conflict evidence, an outdated candidate fails the exact-version check, and an accepted read cannot precede the latest logical fence. A target meeting the source and target floor checks rejects an old observation after the source fence has been reclaimed. | `StageRedisFenceGC`, OCC's virtual floor, and source and target readiness at split cutover. |

The proofs assume a complete fixed roster, durable Raft state and receipts across leadership changes, and a drain scan that covers every live and staged dependency at the cutoff. They model the replica observations used to admit a batch. Verification of the Go code, Raft transport, Pebble durability, and races between observations in different groups remains a separate obligation exercised by integration tests. The proposed dynamic-roster design needs its own proof of participant coverage across incarnations.

## Acceptance criteria for broader rollout

| Scenario | Required result |
| --- | --- |
| Secondary unavailable after the primary records a decision | Preserve the decision until every participant durably confirms resolution. After recovery, apply committed data and discard rolled-back intents. |
| Delayed PREPARE, COMMIT, ABORT, or retry | Preserve the existing outcome while the transaction is still recoverable. After retirement, return expired history without recreating values, locks, intents, or decisions. |
| Delete and recreate a Redis key, or change its type, between scan and apply | Preserve the replacement fence and reject a stale EXEC. Fresh transactions see the recreated value and type. |
| Backup pin, migration, or rollback overlaps GC | The protected read or transfer retains the necessary evidence. Restored and migrated data agree with a control run. |
| Leader changes before proposal, before apply, or before the response | A new leader, restart, or snapshot install resumes without reapplying a destructive batch or skipping data. |
| Compaction against a persistent control | Compare allocated SST, WAL, Raft log, snapshot, and total size with equivalent inputs and retention. Reopen both arms and check user values, retained records, and physically reclaimed versions. Report any temporary WAL increase separately. |

The online workers bound cursor work, candidate count, and proposal size. They rely on replicated state at apply time and keep RPCs and local-clock observations outside the FSM. Physical compaction is measured separately from logical retirement, which only certifies that the underlying history may be removed.
