# Retire obsolete bookkeeping from Pebble scans

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Scope

Commit 486425160 made Pebble storage and recovery require MVCC v2.
It removed the legacy page scanner and the recovery path that tracked
overlapping physical prefixes. Only a unit test still called
`forwardScanPrefixes.visited`. The V4 lock scanner still supplied a
budget for the removed version probes, but no scanner read it.

In the current format all versions of a logical key form one ordered
range. The MemComparable scanner seeks past that range after examining
a candidate. For a reverse scan it starts at the last entry and uses
`SeekGE` to find the visible version before seeking the preceding key.
The step function returned by `scanIteration` had no consumer.

## Changes

Remove the prefix tracker and its private test, the unused probe budget
and its multiplier. Choose the first iterator position directly in the
MemComparable scanner. Preserve the exported `ErrV4TxnLockScanBudget`
for source compatibility.
Keep the page limits, candidate count, cursor encoding, read budget and
forward and reverse seeks unchanged. This work changes no persisted
data, migration protocol, compatibility check or public API.

## Verification

Exercise `ScanV4TxnLocks` on Pebble with a one-candidate limit. A deleted
lock must use the first page's budget and advance its cursor even when
the page has no visible rows. Use successive keys ending in zero bytes
to check that resuming includes the immediate extension. Multiple versions
of a live lock must yield its latest value once. The final page must end
at the lock namespace boundary.

The new test caught both cursor errors that the old prefix test missed
in temporary Go overlays. One advanced only on visible rows. The other
skipped extensions. The store suite and selected V4 drain and prepare
evidence tests passed under `-race`. Median allocations and bytes per
operation were unchanged in both directions of
`BenchmarkPebblePublicScanFormats`. Lint and the Jepsen suite passed.
