# Use a generic ordered tree for in-memory MVCC

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Replace the any-based ordered index and iterators with a generic ordered byte-key index of version slices. Keep byte ordering, nil bounds, reverse seek, physical limits, overlay isolation and snapshot format. Test reads, writes, recovery and migration.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
