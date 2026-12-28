# Verify migration drain inventories after snapshot restore

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

A group with no outstanding migration history can publish an explicit
empty job list. A missing list is invalid. A completed job also carries
the terminal outcomes for each bracket. Both inventories can permit
activation, so a successful drain check alone cannot distinguish them.

After the MVCC v2 cutover in 486425160, the three snapshot cases in
`TestRouteScopedMigrationDrainSurvivesSnapshot` all used the same v2 writer
and published a completed job. The case labelled as empty never tested an
empty list. The SST flag only participated in selecting the job list.
The online cleanup and readiness tests also ran identical v2 fixtures
under two format names.

## Change

Use the current Pebble format in the drain fixture and remove its unused
format and option parameters. Keep each distinct readiness scenario and
both online cleanup sides. Drop the duplicate layout loops.

Exercise the native v2 snapshot writer and restore with an explicit empty
list and a completed job with both imported and empty brackets. Read the
restored inventory and compare all fields with the published input.
Preserve the preflight and restored activation checks, including rejection
at a stale or superseded index. Keep the missing-list rejection case.

Only tests change. The inventory codec, snapshot reader, activation rules
and legacy migration checks remain unchanged.

## Verification

Two temporary Go overlays changed the snapshot writer. One omitted the
empty inventory. The other replaced a completed job with a valid empty
list. Both passed the old test. The revised test caught the missing
inventory on readback and the lost job in the full inventory comparison.

Both cases passed five times under `-race` with the normal writer.
The full store package, including migration drain and activation tests,
also passed under `-race`. Lint reported no issues.
