# Retire duplicate SST snapshot fixtures

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

The native Pebble snapshot writer always emits v2. Some tests still run a
single-element format loop or pass a constant false SST flag. Other tables
route an SST label to the same native constructor. The backup reader only
checks a header inside a branch that never runs.

## Scope

- Remove obsolete selectors from the affected store, backup, FSM and etcd
  tests. Reject unsupported fixture labels in shared constructors and share
  the partition snapshot source where the cases coincide.
- Preserve in-memory and native stores, external preparation, encryption,
  configuration and timestamp scenarios where present. Check the actual
  native v2 header in the backup reader fixture.
- Keep explicit v1 rejection, obsolete-setting compatibility and physical
  SST file tests. Leave production readers, writers and public APIs intact.

## Verification

Run affected packages with the race detector. Inspect test names and fixture
callers to ensure each distinct path still runs. Probe a retired label against
the shared fixture and confirm it cannot silently select native storage.
