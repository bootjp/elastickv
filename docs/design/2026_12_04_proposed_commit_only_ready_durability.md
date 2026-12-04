# Commit-only Ready durability before FSM application

Status: Proposed
Author: bootjp
Date: 2026-12-04

Proposed for independent review, 2026-12-04. This extends the received-snapshot recovery work without changing Raft messages, snapshot formats, or the client result contract.

## Failure and required guarantee

The WAL implementation calls `raft.MustSync` in `WAL.Save`. A HardState update that changes only `Commit` does not satisfy that predicate. `Save` may leave the commit record in its process buffer even though it returns nil. The synchronous owner currently applies `Ready.CommittedEntries` after `persistReadyToWAL` returns. The FSM can durably record applied index C while the WAL still recovers commit C-1 after `SIGKILL`. The cold marker guard correctly refuses to reopen this state, but the process can become unavailable immediately after an otherwise successful snapshot installation. A clean close is not a crash test because it flushes the WAL.

For every committed index handed to the FSM, the WAL must already have a durable commit record covering that index. No client or peer response dependent on the applied prefix may be released sooner. Failure or ambiguous success of an explicit WAL sync is terminal for that owner turn; it must not apply, ACK, advance, or convert the result to a deterministic mismatch. On restart, the existing marker > recovered commit guard remains fail-closed and retains evidence.

## Synchronous owner

`persistReady` continues to append entries and HardState through `persistReadyToWAL` before `applyAndDispatchReady`. When `Ready` contains a nonempty HardState with a positive commit and no entries, explicitly call `Storage.Sync()` after `Save` and before returning. This includes term/vote changes with a commit; an occasional redundant sync is preferable to assuming the WAL writer's prior state. Entry-bearing Ready retains WAL's existing durable `Save` contract, and snapshot Ready retains the separately verified `SaveSnap -> HardState Save -> Sync -> Restore` barrier. Empty and noncommitting Ready do not add a sync. Preserve the native `Ready` and `Advance` order.

## Ordinary cold selection

A process may die while the new Sync is in progress, after the commit bytes become readable from the kernel page cache but before they are stable. An ordinary restart with no pending snapshot must not replay that readable commit into a durable FSM marker and publish it before stabilizing the selected WAL. Under the existing exclusive group-root owner, inventory and verify the canonical WAL selection first, then sync every selected WAL segment and the WAL directory before any cold replay, skip, applied-index setter, policy publication, or native response. Sync the exact selected snapshot descriptor, its directory and the verified file-backed payload when that evidence will be used for later cold selection. Keep their identity/inode checks across stabilization. A failed or ambiguous sync leaves the original files and marker intact and prevents Open. The existing pending-candidate resync remains in force; no-pending ordinary selection needs the same durability property. An already durable marker above the *readable* commit still fails closed before replay or publication; this barrier never invents a higher commit or repairs a divergent image.

## Asynchronous owner

`persistAsyncStorageAppend` uses the same `persistReadyToWAL` helper, so a commit-only append with no responses must also establish a durable prefix before reporting disk-task completion. Otherwise an apply task whose `diskFence` names that completion can publish an FSM marker against an unsynced commit. The existing response-only flush remains necessary because it can cover earlier buffered writes even when its own message has no HardState or entries. Avoid a second flush for a commit-only message with responses after the helper already synced it; preserve response order and the opaque local messages. Do not change admission, queue bounds, or batching deadlines.

Hold the commit-only Sync open in a test while an apply task depends on its `diskIssued` sequence. No apply, self/remote response or readiness publication may pass the disk fence. On Sync failure, `diskRetired` may advance for cleanup, but the first failure stays latched, dependent apply is not submitted and no response routes. On success, route each original response exactly once in order. `Advance` belongs to the synchronous owner; assert it does not occur before its own Sync.

## Evidence and performance

Add a storage recorder that returns success from `Save` without syncing. Verify `save -> sync -> apply/response` for commit-only Ready in both owner modes, including zero responses, and verify a failed `Sync` prevents apply, ACK, and `Advance`. Verify an entry-bearing Ready and response-only message retain their contracts. Update the existing response-free commit test, which currently expects only `save`.

Use a real, ordinary commit-only turn after a received snapshot installation has completed and pending is absent. Kill inside Sync *after* the commit becomes readable. Open against those dirty pages, then model loss of the unsynced prefix across a second crash. A held or failed startup stabilization must leave the prior marker and rows unchanged, with no response; successful stabilization must survive two fresh opens of the same directories with the expected rows and exact response counts. Separately kill after successful apply as a positive control. The existing pending-snapshot crash fixture does not substitute for this ordinary replay test. A clean-close-only test is insufficient.

The extra flush can affect throughput and p99, especially for a single-item commit-only turn. Keep the acceptance rule in `2026_11_20_proposed_single_key_mvcc_cas.md` and host protocol in `2026_12_02_single_key_mvcc_cas_host_benchmark.md` unchanged: ten alternating matched pairs, each with 30-second warmup and 120-second decision window at the frozen 80% calibrated passing rate. Paired upper successful-p99 limits are 0.90 primary and 1.05 hot; lower successful-goodput ratio is at least 0.95 in both. Each arm retains the one-second scheduled-arrival deadline, zero UNKNOWN, at most 1% combined misses and unsent work, and at least 1,000 successes for evaluated p99. Record the cost in those exact cells. If the gate fails, design a separately reviewed finite batching strategy that preserves the per-prefix WAL durability and response fence; never omit the sync or advance the FSM early for a favorable benchmark.

## Caller audit and compatibility

Audit both callers of `persistReadyToWAL`: synchronous `Engine.persistReady` and asynchronous `persistAsyncStorageAppend`, plus the latter's disk-task completion, apply fence and response routing. Audit direct `Open` and factory cold-start callers for the ordinary selection barrier. Existing snapshot and local-checkpoint paths retain their independent barriers. No storage format, marker meaning, wire response, client error, configuration epoch, or recovery authority changes. The marker guard continues to reject old crash cuts where the WAL commit is genuinely behind; this change prevents creating new such cuts from commit-only Ready turns.
