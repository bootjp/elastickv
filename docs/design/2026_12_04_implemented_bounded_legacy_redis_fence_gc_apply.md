# Bounded Raft apply for legacy Redis fence retirement

## Problem

Legacy Redis fence retirement checks the latest stored value for every key in several collection-member and delta prefixes. A removed collection can leave many member tombstones and older values. A single candidate can make the Raft apply thread scan that history and retain a map of encountered keys while holding the store’s apply lock. Replicas compact independently, so a cutoff based on local iterator work inside Raft apply could produce different retirement decisions for the same entry.

## Implementation

Before proposing a batch, the settled leader inspects each candidate and its protected logical-key representations in one Pebble snapshot tied to a known applied Raft index. The existing capture, version, ownership, backup, and retention conditions still apply. A candidate is eligible only if the leader completes its checks. The leader limits each candidate to 4,096 physical rows across its protection prefixes and retains candidates whose absence cannot be established within that limit. This limit applies to observation only.

The internal Raft command carries the observed index and the eligible positions within the original plan batch. The plan digest, candidate order, and receipt cursor keep their current meaning. The admin RPC and plan file retain their formats.

A replica applies the evidence only if the observation index is exactly the predecessor of the GC entry. An intervening entry invalidates the observation, even if it affected an unrelated key. The stale entry writes neither tombstones nor a receipt. The client can reconcile the result and resume the same plan without losing the candidate. The proof establishes that the observed candidate version is still the latest. Replica apply keeps the current admission checks and verifies the value with a point read of that version before staging a tombstone. It uses the existing conflict read floor and retirement receipt.

The leader checks its term, configuration, and applied index on both sides of the snapshot observation. A missing durable applied index or one ahead of the settled engine index prevents the proposal. Entries that make no storage mutation can leave the durable index behind the engine index. The maintenance endpoint requires a single data group that applies logical Redis writes through Raft. Introducing a local write path that can change protected logical state requires an additional fence before using this proof. Local MVCC compaction can retain or reclaim obsolete versions while preserving the newest logical state.

The capability check requires protocol version 9. The legacy command body carries a version byte before the JSON payload so a build using the other command format halts on replay. Entries with missing or invalid protection evidence retain the candidates.

## Operational tradeoff

A batch can lose its slot to another Raft entry between the observation and the proposal. The maintenance command can pause and resume at the same cursor during a quieter interval. This keeps candidate prefix scans out of the Raft apply thread without introducing a new per-key counter or a keyspace backfill.

## Regression coverage

- Recreate a logical key between observation and apply, including a member write that leaves the candidate fence unchanged. Verify that the fence and receipt survive unchanged.
- Apply the same retirement to replicas with different amounts of obsolete collection history. Verify that their receipts and retirement outcomes agree.
- Use a candidate whose protection check exceeds the leader’s observation budget. Verify that it is retained and that the Raft apply path performs no candidate prefix scan.
- Exercise duplicate proposals, capture version checks, backup pins, transaction drain, leadership transfer, and an outdated replica.
