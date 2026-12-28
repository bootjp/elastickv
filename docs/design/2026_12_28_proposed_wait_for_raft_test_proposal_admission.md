# Wait for proposal admission in Raft route tests

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

The async checkpoint case of TestMVCCAddresslessLearnerRetryKeepsConcurrentAddress
can fail at checkLateAddressQuorum after a restart. The recovered leader
temporarily pauses bulk admission. Engine.reservePipelineProposal returns
errStorageWorkBackpressure before copying the payload, allocating a request
ID or sending to Raft. A single refused attempt does not exercise the
recovered route.

Two other fixtures already retry this rejection. The asynchronous storage
fixture consumes it internally, so the outer retry in
proposePipelineFailureWithoutFollower is unreachable. See the
[asynchronous storage design](2026_10_30_partial_raft_async_storage_writes.md).

## Scope

- Use a shared test helper in the quorum, asynchronous storage and native
  snapshot fixtures. Retry only a nil result with the specific pre-admission
  error. Respect the caller's context, wait briefly between attempts and
  return immediately on success or any other outcome.
- Keep the three-second proposal deadline, original payload, leadership
  checks and follower apply check. Preserve direct admission tests, which
  must observe rejections. Do not change production retry or Raft behavior.
- In the failure fixture, fail if a proposal finishes before the expected
  WAL write. Remove the second retry and keep the engine-stop and timeout
  cases.

## Validation

Reproduce a single pre-admission refusal in the async quorum case with a
temporary test overlay. Verify that permanent backpressure still times
out and other errors are surfaced. Run repeated route tests, the storage
pipeline and snapshot fixtures, the etcd engine package and lint.
