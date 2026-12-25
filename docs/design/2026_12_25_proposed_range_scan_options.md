# Range scan options

Status: Proposed
Author: bootjp
Date: 2026-12-25

## Decisions

Keep public methods and proxy messages compatible. Internal scanRange holds
physical bounds and the visible limit. scanReadFence carries the MVCC timestamp,
route version and logical route bounds. A value-copy scanOptions combines them
with direction, route clamping and duplicate handling. Pass the target group and
route ownership lists separately so dispatch and filtering remain distinct.

Build options once at entry, pass them through forward, reverse, explicit-group
and promoted scans. Derive subranges on copies. Do not conflate a nil upper bound
with an empty key, mutate caller-owned slices or weaken the observed route version.
Preserve staged scan views, physical budgets, pagination and key-only semantics.

## Verification and rollback

Run race tests for route bounds, staged visibility, generation ownership, key-only
and reverse scans, migration and proxy reads. Check lint and imports. Revert the
implementation to roll back. No persistence or wire changes are needed.
