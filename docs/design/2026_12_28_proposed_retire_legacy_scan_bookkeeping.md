# Retire obsolete bookkeeping from Pebble scans

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Scope

Commit 486425160 made Pebble storage and recovery require MVCC v2.
It removed the legacy page scanner and the recovery path that tracked
overlapping physical prefixes. Only a unit test still calls
`forwardScanPrefixes.visited`. The V4 lock scanner still supplies a
budget for the removed version probes, but no scanner reads it.

In the current format all versions of a logical key form one ordered
range. The MemComparable scanner seeks past that range after examining
a candidate. For a reverse scan it starts at the last entry and uses
`SeekGE` to find the visible version before seeking the preceding key.
The step function returned by `scanIteration` has no consumer.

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

Confirm the test detects a cursor derived only from visible rows and
a cursor that skips extensions. Run the store tests and the V4 drain and
prepare evidence tests with the race detector. Compare both directions
of `BenchmarkPebblePublicScanFormats` before and after the change. Check
lint and run the Jepsen suite.
