# Centralize migration target readiness lookup

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Current store and caller policy

Migration routing, readiness updates, configuration checks and apply guards
all ask the current FSM store for a `MigrationTargetReadinessReader`.
Add a private accessor returning the reader and a support flag. Resolve
`f.store` on each call, including after a store replacement. Readiness
values and errors remain live. Keep the independent check for a writer
when a mutation needs both capabilities.

Each caller keeps its policy for an unsupported store. Ordinary requests
can still use the original route. Readiness publication and guarded
ownership operations that require the reader still fail. Preserve the
ordering of control metadata checks, lock boundaries and invalidation.
There is no change to persisted records or the public store interface.

## Verification

Test an unsupported wrapper, a reader without a writer and replacement of
the active store. Check required and optional paths with the race detector.
Run migration coverage and the scheduled Jepsen stress workloads.
