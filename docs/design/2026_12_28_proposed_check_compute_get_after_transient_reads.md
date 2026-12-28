# Check compute GET results after transient reads

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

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

Repeat missing-key reads on a real storage process. In temporary probes
accept a transient failure followed by the right result, reject a wrong
first value immediately and fail persistent TRYAGAIN at the deadline.
Run the endpoint and split tests with the race detector.
