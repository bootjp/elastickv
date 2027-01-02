# Share the physical scan limit contract

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Shared optional scan interface

Define the forward and reverse physical-limit methods together in the
store package. Share one checked lookup across KV, read requests and
Redis Lua. Keep the public MVCC interface unchanged. Lua still passes
the original store into the request-scoped read path. Detect support on
the current store without retaining it across changes.

## Boundaries and verification

Do not combine visible row limits with physical work limits. Preserve
direction, cursor bounds, timestamp fences and the limited flag. Keep
unsupported-store handling local to each caller, including local and
remote fallback policy and conservative absence checks. Methods for
exact fallback remain independent.

Check both directions, unsupported and partial implementations, tombstones,
forwarding, read scope and early termination. Run KV and Redis tests with
the race detector, then the scheduled Jepsen stress workloads.
