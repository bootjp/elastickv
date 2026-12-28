# Wait for proposal admission in Raft route tests

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The async checkpoint case of TestMVCCAddresslessLearnerRetryKeepsConcurrentAddress
can fail at checkLateAddressQuorum after a restart. The recovered leader
temporarily pauses bulk admission. Engine.reservePipelineProposal returns
errStorageWorkBackpressure before copying the payload, allocating a request
ID or sending to Raft. A single refused attempt does not exercise the
recovered route.

The same refusal occurred after leadership transfer in the asynchronous
snapshot self-address test. The new leader had advertised its address
but still had bulk admission paused. The final proposal failed before
the test could check the return path from the remaining voter.

Two other fixtures already retry this rejection. The asynchronous storage
fixture consumes it internally, so the outer retry in
proposePipelineFailureWithoutFollower is unreachable. See the
[asynchronous storage design](2026_10_30_partial_raft_async_storage_writes.md).

## Scope

- Use a shared test helper in the learner quorum, asynchronous storage,
  native snapshot and snapshot self-address fixtures. Retry only a nil
  result with the specific pre-admission error. Respect the caller's
  context, wait briefly between attempts and return immediately on
  success or any other outcome.
- Keep the three-second learner quorum deadline and use the same limit
  for the final proposal after leadership transfer. Keep the original
  payload, leadership checks and follower apply check. Preserve direct
  admission tests, which must observe rejections. Do not change production
  retry or Raft behavior.
- In the failure fixture, fail if a proposal finishes before the expected
  WAL write. Remove the second retry and keep the engine-stop and timeout
  cases.

## Validation

Reproduce a single pre-admission refusal in the async quorum case with a
temporary test overlay. Verify that permanent backpressure still times
out and other errors are surfaced. Run repeated route tests, the storage
pipeline and snapshot fixtures, the etcd engine package and lint.

## Result

The four fixtures now share a context-aware wait. The WAL failure test
reports an unexpected completion immediately. The reservation test still
calls Engine.Propose directly.

The route tests share the PUT and the check that the remaining follower
applies the committed index. Each supplies its original value and parent
context. After leadership transfer, the snapshot self-address test gives
the final proposal three seconds within the original twenty-second
context. It still checks the advertised address and term, takes the third
voter offline and restarts the leader after the follower check.

A temporary Go overlay returned one wrapped admission refusal for the
post-restart quorum check. The original async learner retry case failed
at the same assertion as the full suite. The revised test committed and
observed the proposal on its follower. With continuous refusals the
deadline still expired. A stale admission term failed on its first
occurrence without a retry.

The same overlay checks on the new leader reproduced the self-address
failure on the original test. The revised test passed after one refusal,
timed out under continued pressure and returned the stale term error on
the first attempt.

All 16 focused tests passed four times under the race detector. The
full etcd engine race suite passed 941 top-level tests and skipped 16
power-cut or crash-child cases. Package lint reported zero issues.
