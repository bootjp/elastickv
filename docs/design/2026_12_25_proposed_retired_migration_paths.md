# Retire obsolete migration paths and test-only entry points

Status: Proposed
Author: bootjp
Date: 2026-12-25

## Motivation

The split planner still has a helper that marks a job complete without moving
data. Only tests call it. Redis tests also drive a standalone TTL migration
loop, although the server now schedules migration and delta compaction
together. A test of the old loop can pass while the real scheduler starves
a shard.

## Plan

1. Remove the same-group completion shortcut and its private call chain.
   Check the route constraints through `InitializeSplitJobPlan` and retain
   coverage of concrete internal keys through `IsMigrationKnownInternalKey`.
   Exercise the autosplit gate's failure cases once, checking both returned
   values and the catalog read timestamp.
2. Keep one cursor under the background rotation lock. Test cancellation
   and resumption across shard leaders through `DeltaCompactor.SyncOnce`.
   Keep the separate per-plan scan positions and progress reporting.
3. Compare executable reachability with and without tests. Remove the unused
   proxy placeholder and redundant entry points. Call live read, apply and
   transport paths in tests. Keep fixture encoders and state inspection in
   test files. Verify legacy SQS scan bounds against the expected interval.

## Compatibility and checks

This removes Go symbols for which the repository has no runtime caller.
External Go callers of `AdvanceSameGroupNoop`, `ErrMigrationDataMoveRequired`,
`MigrationKnownInternalPrefixes`, `NewNoopBackend` or `DualWriter.Secondary`
would need to adjust. Preserve wire formats, on-disk data, rolling-upgrade
readers, split transfers, and backup retention. A rollback needs only a
code revert.

Check references across build tags, compare the call graphs, run Go tests
with the race detector, lint the tree and run the parent Jepsen suite with
the pinned Redis client sources.
