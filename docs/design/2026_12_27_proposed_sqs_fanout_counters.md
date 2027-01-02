# Keep typed per-queue SQS fanout counters

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Keep one atomic counter per queue in a zero-value typed registry. Synchronize publication, lookup and deletion. Retain independent per-queue round robin, no allocation for a single partition, counter reset on queue deletion and read-only continuation peeks. Verify the concurrent fast path and measure the cost of lookup under contention.

## Concurrent reads

A single read lock still updates shared state on every lookup. In a local four-worker comparison with 64 queues, the median time to select a partition rose from 16 ns to 87 ns. The median cost of an empty four-partition receive rose from 2.35 to 2.41 microseconds. Measure the registry and the receive path separately.

Split the registry into 64 fixed stripes selected by a process-local string hash. The hash selects a lock only. The full queue name identifies the counter, and the SQS partition mapping stays unchanged. Each stripe owns a lazily allocated typed map and may publish one of its entries through an atomic pointer. A matching name can reuse the published counter without taking the mutex. Misses use the map under the stripe lock. Publish on creation and refill an empty slot on a later lookup, so colliding reads do not continually evict each other.

Publish and invalidate under the same lock. Deletion removes the map entry and clears the slot if it points to that entry. A receiver that already acquired a pointer can finish on it, but it cannot publish it again or increment a recreated queue's counter. A stripe with no queues retains no counter references. The constant space for stripes replaces a single shared lock and avoids copying the full registry when queues change.

Cover concurrent first use, colliding queue names, deletion of both cached and uncached entries, and recreation while old pointers are held. Check the single-partition fast path. Measure one, 64 and 1,024 active queues without using timings as test assertions.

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
