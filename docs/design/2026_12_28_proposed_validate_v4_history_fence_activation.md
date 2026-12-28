# Validate both V4 history activation proposals

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

After restart, the protected split test sends two idempotent proposals
before publishing the migration route. The test performs both operations
inside an assertion poll. A rejected apply can disappear behind the next
attempt and a missing commit index is never examined. An overlay on the
existing fixture accepted a bad response or a zero index on either
proposal. It also canceled every fence that took 1.1 seconds, despite
the 15-second readiness window. A real split run reported cancellation
during this step. The logs do not establish the cause of that cancellation.

## Scope

- Keep the initial commit timestamp fence and version identity activation
  in order, in one data admission per attempt. Sample the version CAS
  proof after the first acknowledgement. Finish each admission once.
- Apply the existing readiness deadline across both proposals and all
  attempts. Honor an earlier parent deadline. Retry only temporary
  admission or leader changes, with fresh admission and a bounded wait.
  An invalid successful reply or a rejected apply is terminal. Both
  proposals must return a non-nil result, a positive commit index and
  a nil response.
- Keep the route publication, snapshot progress after cutover, timestamp
  allocation and all production logic unchanged. See the
  [snapshot progress design](2026_12_27_proposed_v4_redis_snapshot_progress.md).

## Validation

Use the existing bootstrap fixture and a recording engine to check the
order, proof, admission lifetime, cancellation and the first bad reply
at either step. Re-run the delayed proposal with a temporary overlay.
Run the real protected split with race detection, server tests and lint.
