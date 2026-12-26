# Keep typed per-queue SQS fanout counters

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Keep one atomic counter per queue in a zero-value typed registry. Synchronize publication, lookup and deletion. Retain independent per-queue round robin, no allocation for a single partition, counter reset on queue deletion and read-only continuation peeks. Verify the concurrent fast path and measure the cost of lookup under contention.

## Verification and rollback

Run targeted race tests in `adapter`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.

## Refactoring checklist

This list tracks independent changes. Only the first entry belongs to this PR.

1. Keep typed per-queue SQS fanout counters (`design/sqs-fanout-counters`)
2. Use a typed leader version cache (`design/admin-version-cache`)
3. Centralize filesystem journal routing checks (`design/filesystem-journal-routes`)
4. Bind optional SQS throttle observers during configuration (`design/sqs-observer-ports`)
5. Centralize learner metadata access (`design/learner-metadata-access`)
6. Isolate native storage access for verified WAL routes (`design/wal-route-storage`)
7. Share migration catalog capability checks (`design/migration-catalog-ports`)
