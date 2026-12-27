# Verify migration drain inventories after snapshot restore

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

A group with no outstanding migration history can publish an explicit
empty job list. A missing list is invalid. A completed job also carries
the terminal outcomes for each bracket. Both inventories can permit
activation, so a successful drain check alone cannot distinguish them.

After the MVCC v2 cutover in 486425160, the three snapshot cases in
`TestRouteScopedMigrationDrainSurvivesSnapshot` all use the same v2 writer
and publish a completed job. The case labelled as empty never tests an
empty list. The SST flag only participates in selecting the job list.
The online cleanup and readiness tests also run identical v2 fixtures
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

Check that the snapshot test detects losing an empty list or replacing a
completed job with an empty list. Use temporary overlays outside the branch.
Run the migration drain and activation tests with the race detector, check
the full store package, and run lint.
