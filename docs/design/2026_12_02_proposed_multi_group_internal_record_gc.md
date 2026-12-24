# Multi-group internal record garbage collection

*Redis rollout available. Dynamic decision retirement proposed.*

This design extends [internal record GC](2026_12_02_partial_internal_record_gc.md) to Redis fences in sharded deployments and transaction decisions in deployments where a node can host only some groups or the data-group set can change. It uses durable, scoped evidence so an unavailable group blocks only intervals and ranges for which it may hold an unresolved dependency. [Issue #1590](https://github.com/bootjp/elastickv/issues/1590)

## Implemented scope

Set `ELASTICKV_MULTI_GROUP_REDIS_FENCE_GC=true` on an unprotected multi-group deployment to enable the Redis worker. Each logical batch uses the local Raft-applied catalog or ownership evidence to select stable, locally owned keys. A moving group retains its fences while its split job or migration guards are active. The worker keeps a group-wide conflict floor, so a read below that floor can fail conservatively on unrelated Redis keys. Target readiness inherits the floor and cutover checks that the target replicas retained it. All members, including learners, must support the current GC protocol before retirement or physical reclamation.

Decision retirement continues to require the fixed roster and its previously persisted boundary. A new fixed-roster decision retirement waits for active migration guards on the configured groups and active split jobs in the catalog. Startup rejects a changed roster if any surviving store has a persisted decision GC roster. Dynamic enrollment and incarnation-bound retirement certificates remain prerequisites for reclaiming decisions across group additions and departures.

The [Lean model](../../lean/MultiGroupInternalRecordGC.lean) proves that topology changes cannot erase a participant's recovery obligation, that a replacement incarnation cannot resolve an earlier incarnation's obligation, and that cutover preserves conflict evidence after physical fence removal. The decision model assumes authoritative immutable enrollment and incarnation-bound resolution, which are prerequisites of the proposed dynamic protocol. The Go acceptance tests cover the Redis slice and the fixed-roster fail-closed behavior using real Raft.

## Safety invariants

- An accepted old request has access to the fence or decision evidence it requires. An expired request gets an explicit error before it can recreate a lock, intent, decision, or write.
- A decision remains recoverable until every possible participant has durably resolved the transaction. Evidence identifies the transaction or interval, group incarnation, and applied Raft position. Group ID, wall-clock age, and successful RPC delivery alone cannot establish resolution.
- At ownership cutover, the destination is ready only after it has persisted the retired boundaries and the recovery state for the range. A source range that can still serve reads, resume migration, or receive a rollback keeps its evidence.
- Retirement and its scan cursor survive failover and snapshot installation. A physical deletion removes the exact certified tombstone and the older versions together. Fresh updates retain their own evidence.

## Durable ownership and enrollment

Use the catalog to publish monotonically increasing ownership epochs. A group identity is a group ID plus an incarnation. Recreating a group under the same ID produces a new identity. Record the active, joining, and draining incarnations in replicated state. A participant receipt is valid only for the incarnation and enrollment epoch it names.

For a newly enrolled two-phase transaction, persist a participant manifest at the primary before accepting its first PREPARE. Bind the manifest to the primary key, `StartTS`, ownership epoch, and ordered participant set. Each participant entry binds the keys or spans that group is allowed to prepare. Validate that projection before creating an intent. Use canonical encoding and a manifest digest to make conflicting enrollments and replay distinguishable. An accepted manifest becomes immutable. Routing changes that would introduce a participant cause the attempt to resolve under the existing manifest or retry under a new transaction identity.

Initially extend the existing two-group prepare path, which already has a manifest and an applied home observation. The first increment needs a durable participant resolution receipt. Generalize the same rules to wider transactions after proving two-group recovery. Keep the existing fixed-group sweep for records covered by its fixed roster. Legacy records with unknown participants stay live unless an independently certified historical roster covers their whole lifetime and passes a drain across all its incarnations.

## Decision retirement

| Step | Durable effect |
| --- | --- |
| Verify participant resolution | The participant verifies the manifest, applies or discards the intent through normal recovery, removes the matching lock, and records the decision, manifest digest, and applied position atomically with the last local effect. The receipt also fences repeated PREPARE for that enrollment. |
| Close an interval | Replicate a closing `StartTS` boundary for the relevant enrollment cohort. Issuers avoid the closed interval, and participants refuse new enrollments and PREPARE within it. Existing COMMIT and ABORT can still resolve. |
| Certify retirement | The coordinator verifies exact receipts for every participant that could have enrolled. It publishes a retirement certificate for the cohort only after all relevant groups have applied a boundary rejecting late operations and decision lookups. A lookup returns expired history even when the old commit or rollback row is physically absent. |
| Reclaim | The primary's Raft apply rechecks the exact decision version, retirement certificate, and protected jobs. It writes the tombstone and the next cursor atomically. Physical GC checks local MVCC retention and removes the certified history. |

Read evidence from current leaders after ReadIndex or from a verified, already-applied receipt with an irreversible meaning. An unavailable participant or a verification failure leaves the dependent certificate pending. A retry after a lost response reads the original applied receipt. It cannot enroll a different projection under the same transaction identity or advance a cursor twice. Keep exact completion receipts until the cohort-level boundary makes them redundant.

Use authenticated readback for planners. The FSM validates the certificate against replicated state and performs no peer RPC during apply. Specify the evidence encoding, the authority that records it, and replay behavior before widening GC eligibility. Keep the externally visible retry contract explicit. An expired decision is distinct from a decision that has never been recorded.

### Joining and draining groups

A joining incarnation starts without serving eligibility. Its first serving configuration must have applied the catalog epoch and any inherited retirement and conflict boundaries for its assigned ranges. Stale requests for the prior epoch are rejected at apply.

A draining incarnation remains in historical participant sets until every dependent enrollment has resolved or its owner has accepted responsibility under an explicit handoff. Preserve terminal receipts and recovery records while backups, migration rollback, or a pending decision can still use them. The catalog removes the incarnation from future routing before removing it from retirement proofs. Unavailability alone never certifies removal.

## Redis fences by owned range

Use a replicated conflict boundary for each owned logical range and ownership generation. Route internal fence keys by the same Redis logical key mapping used for reads and writes. Point validation takes the maximum of the exact fence timestamp and the applicable retirement boundary. Multi-key operations and range reads validate every covered generation. A pinned observation must retain its original timestamp and ownership epoch through redirects and retries.

Plan bounded candidate pages from the current owner. Eligibility combines an ordinary MVCC retention bound, the active read and backup requirements, and a valid marked fence version. The apply path compares the exact latest version, marker, and ownership generation before updating the boundary, writing the tombstone, and saving the cursor. Reclamation leaves user data and replacement fences intact. If storage can rewrite a fence at the same timestamp, require a separate generation to distinguish replacements before enabling that path.

Start with retirement on stable, disjoint ranges after a split. Keep the current group-wide inherited boundary as a conservative lower bound when upgrading existing groups. Initialize each child's boundary from its parent's boundary and merge conservatively when ranges are combined. A multi-range transaction that cannot validate its full footprint remains ineligible to proceed with an old observation.

### Migration and backup

Pause new logical retirement on a moving range while the source assembles the cutover witnesses. Transfer the range's conflict boundary, relevant decision retirement boundaries, and still-live recovery records using the same ownership epoch as route readiness. Publish target readiness only after the destination applies the handoff in the destination's Raft log. Verify all destination apply members before publishing the route and recheck the source read fence immediately before cutover. Keep source and destination proofs until rollback is no longer possible. A target that returns an ordinary readiness receipt without the required boundary cannot serve the new epoch.

Order backup admission and retirement through replicated state. A backup that needs a protected history snapshot must acquire a pin before retirement crosses its boundary. Later backups use an eligible snapshot. Replicated snapshots for a group include its retirement state and cursor together with its data. Restore into a new incarnation rejects old requests until the catalog and assigned ownership epochs are installed.

## Implementation order and validation

1. Write the catalog epoch and group-incarnation state machine, including which states may serve or certify retirement. Model joins, removals, migration rollback, delayed messages, and stale snapshot installation. Establish that reclamation never precedes the last live dependency.
2. Add per-range Redis conflict boundaries in shadow mode and compare decisions with the existing group-wide floor. Verify delete and recreate, type changes, cross-range EXEC, range split and merge, and migration after physical reclamation. Enable destructive batches only after all apply members understand the protocol.
3. Extend the two-group prepare protocol with durable resolution receipts. Run with separated group placement and interrupt the primary and secondary before decision, after decision, and after terminal application but before the response. Confirm that unresolved or unreachable participants hold GC, that late messages cannot recreate state, and that a replacement incarnation cannot satisfy an old receipt.
4. Exercise mixed versions, membership changes, backup pins, cutover and rollback, leader transfer, and snapshot restore in real Raft. Measure live and allocated bytes against an identical no-GC control and report transient as well as settled WAL. Track retained records by reason so rollout can distinguish live dependencies from missing capability or ownership evidence.

The first implementation review should settle where the authoritative incarnation history lives, how long it must be retained, and which evidence can be summarized by a monotonic boundary. Dynamic group changes remain a separate rollout from the fixed-group worker.

## Jepsen regression

Run `bash scripts/jepsen-redis-gc.sh single` or `bash scripts/jepsen-redis-gc.sh multi` from the repository root on an isolated machine with Java 21 and Leiningen. Both cases use three replicas, check Redis list-append histories for strict serializability, require a recorded leader transfer, and verify successful write transactions and physical fence reclamation for both key prefixes. The multi-group case creates a Redis fence through `EXEC` before splitting, then runs the append workload on both key ranges. It transfers leadership of group 2 and requires physical reclamation on that group for both the migrated fence and a key created after cutover.

`TestSplitMigrationThreeNodeTwoGroupAcceptance` follows an existing Redis
list across the split and checks `EXEC`, direct `RPUSH` after a destination
leader change, and creation of a new list through the Redis endpoint on the
catalog group's leader. A legacy fallback on the retired source can confirm
absence when ownership evidence matches the current route and bounded probes
find no committed rows, locks, or intents at the transaction's read timestamp.
An inconclusive probe preserves the cutover rejection.

Enable `--readWatermarkAdvance` on every peer before serving Redis requests
that read across the logical owner and compatibility groups. The Redis
snapshot raises each lagging group's applied watermark to the shared read
timestamp before reading. This prevents a late one-phase write below that
timestamp from escaping OCC. Peers without the watermark entry must be
upgraded before enabling it.

The runner builds a test-only overlay with an eight-second MVCC retention window and records physical deletions after the Pebble batch commits. The CI matrix archives the Jepsen history and server logs for each topology.
