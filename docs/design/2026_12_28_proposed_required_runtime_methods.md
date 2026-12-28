# Use the required store and Raft engine methods directly

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Required methods

Every `store.MVCCStore` provides per-prefix conflict counts. Every
`raftengine.Engine` exposes status and leadership verification. Rechecking
these contracts at run time obscures the cases in which the component itself
can be absent.

Pass the configured store directly to monitoring, skipping missing runtimes
and stores. Resolve the current snapshot engine **on every callback** and
call `VerifyLeader` through the engine interface. A closed engine still
returns the invalid-options error. Forward verification failures with context.

## Two-group admission

Share the initial leader and term check between proposal and terminal reads.
The shared check reports `ErrNotLeader` for a missing engine or a follower.
The terminal path still rejects a missing store or engine earlier with
`ErrTwoGroupAdmission`. A leader at term zero
reports `ErrStaleAdmissionTerm`. Keep the proposal's verification and optional
term-fenced proposer check. The terminal path must still check both term and
leadership after the linearizable read. Leave metadata availability checks
and error precedence at their current boundaries.

## Verification

Exercise missing and configured stores, engine replacement between callbacks,
leader changes and zero terms. Run the two-group, snapshot and monitoring
tests with the race detector, then the scheduled Jepsen stress workloads.
No encoding, persisted state or public interface changes are required.
