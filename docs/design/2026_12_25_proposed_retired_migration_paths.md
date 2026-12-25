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

## Snapshot transport

The RPC validates metadata before accepting a payload. It reserves the FSM
index before creating the spool and releases that reservation on failure.
Only direct test calls to the old chunk reader can reserve an index again
during finalization. Remove that alternate path. Test the RPC with the
metadata and first payload together and apart, including a failed directory
sync after publishing the hard link. Check the temporary file location
while receiving, before publication removes the spool name. Keep the
inline fallback and the digest-only path for retries of snapshots that
the receiver has already applied.

## Sequence tests

The two long gRPC tests can lose a read fence during a leader change.
Use the same bounded read retry for Get and RawGet, including the read
that checks an uncertain write. Keep the 9,999 iterations, equality checks
and mutation retry policy unchanged. A storage error must still fail.

## Test preconditions

A prepared DynamoDB delete must receive its commit timestamp before the
condition check seals the read. Reserve it through the leader and hold
the commit until the guard observes the lock. Exercise consecutive logical
ticks so the test catches collisions within one physical millisecond.

Use a reader that returns a known error to check that Pebble restore waits
for the maintenance lock. An empty input replaces the database and can
mask a missing lock behind disk writes. Keep the separate test that
restores an empty snapshot and checks data and retention metadata.

Wait for every replica to apply the activation entry before stopping the
mixed-format cluster for migration. A leader response alone does not
establish the followers' startup cuts. For the Redis fence GC comparison,
wait for Pebble to finish deleting obsolete files in both reopened stores
before measuring disk usage.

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
