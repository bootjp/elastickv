# Bounded Raft apply for legacy Redis fence retirement

## Problem

Legacy Redis fence retirement checks the latest stored value for every key in several collection-member and delta prefixes. A removed collection can leave many member tombstones and older values. A single candidate can make the Raft apply thread scan that history and retain a map of encountered keys while holding the store’s apply lock. Replicas compact independently, so a cutoff based on local iterator work inside Raft apply could produce different retirement decisions for the same entry.

## Proposal

Before proposing a batch, the settled leader inspects each candidate and its protected logical-key representations in one Pebble snapshot tied to a known applied Raft index. The existing capture, version, ownership, backup, and retention conditions still apply. A candidate is eligible only if the leader completes its checks. The leader can limit the inspection work per candidate and retain candidates whose absence cannot be established within that limit. This limit applies to observation only.

The internal Raft command carries the observed index and the eligible positions within the original plan batch. The plan digest, candidate order, and receipt cursor keep their current meaning. The admin RPC and plan file formats can stay as they are.

A replica applies the evidence only if the observation index is exactly the predecessor of the GC entry. An intervening entry invalidates the observation, even if it affected an unrelated key. The stale entry writes neither tombstones nor a receipt. The client can reconcile the result and resume the same plan without losing the candidate. Replica apply keeps the current admission checks and verifies the exact candidate fence value before staging a tombstone. It uses the existing conflict read floor and retirement receipt.

The leader must verify that the observation corresponds to a settled applied index and that the storage snapshot did not include a later data mutation. The implementation must account for the durable applied index lagging entries that made no storage mutation. Admission must establish that applicable logical data writes are applied through that Raft group. Any local storage path that can create or modify protected logical state outside it needs an additional fence before this proof can be used. Local MVCC compaction can retain or reclaim obsolete versions while preserving the newest logical state.

The replica capability check must distinguish the new command semantics from a build that independently scans history during apply. Entries with missing or invalid evidence retain the candidates.

## Operational tradeoff

A batch can lose its slot to another Raft entry between the observation and the proposal. The maintenance command can pause and resume at the same cursor during a quieter interval. This keeps candidate prefix scans out of the Raft apply thread without introducing a new per-key counter or a keyspace backfill.

## Verification

- Recreate a logical key between observation and apply, including a member write that leaves the candidate fence unchanged. Verify that the fence and receipt survive unchanged.
- Apply the same retirement to replicas with different amounts of obsolete collection history. Verify that their receipts and retirement outcomes agree.
- Use a candidate whose protection check exceeds the leader’s observation budget. Verify that it is retained and that the Raft apply path performs no candidate prefix scan.
- Exercise duplicate proposals, capture version checks, backup pins, transaction drain, leadership transfer, and an outdated replica.
