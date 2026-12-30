# Check compute GET results after transient reads

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

The storage-only endpoint test assumes that after the first successful GET
the next one cannot fail transiently. A missing-key check received TRYAGAIN
[in CI](https://github.com/bootjp/elastickv/actions/runs/52226967207/job/161505728717).
Repeating that GET on the base revision reproduced the failure. The Raft
index advanced without a change in commit timestamp during the read.

Each [compute GET](../redis_compute.md) selects its own snapshot. A later
advance can invalidate a read. Only a null bulk response proves absence.
The initial readiness check also retries wrong values until one matches.

## Scope

- Share the split test's bounded GET assertion with the storage-only
  endpoint test. Issue a new GET only after a TRYAGAIN reply. Compare the
  first other reply exactly, including the expected value before and after
  the rejected write and the null bulk response for the missing key.
- Retain the existing timeout and interval. Keep the permission check,
  post-shutdown read, write calls and continuous transition checks strict.
- Make no changes to clients, servers, snapshot validation or retry policy
  outside these tests.

## Verification

Five endpoint runs and the five selected compute tests passed under the
race detector, including transfer and split. Three batches of 500 real
missing-key checks passed after three transient replies in total. Separate
probes accepted a transient error followed by a correct reply, rejected a
wrong value and a malformed error immediately, and failed persistent
TRYAGAIN at the existing deadline.
