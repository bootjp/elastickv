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
- Stagger the two source election timers in the self-address fixture so
  the initial leader check can run with the third voter partitioned.
  Keep the five-second leader check and the real vote exchange.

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

### Elect the first source before testing the route

With voter A isolated, both snapshot sources started elections at term
5 and voted for themselves. Each rejected the other's vote. Less than
two seconds remained in the five-second leader check, too little for
either source's next election. This failure preceded the address change
and the proposal admission check.

Keep the first source's normal election interval. At the fixture's
20 ms tick, its initial timeout is 2 to 3.98 seconds. Set the second
source's election timeout to at least six seconds from startup. Wait
for the first source to become leader within the original five seconds.
It still needs the second source's vote. This removes the branch that
picked a follower after accepting either leader. The longer election
timeout applies only to the second source, including after the initial
election. Keep the explicit transfer to A and all checks of its address,
term, quorum and restart.

### Regression checks

One temporary Go overlay selected an election timeout of 1.6 times each
source's configured tick count. It delayed pre-vote requests by 750 ms
and vote requests by 250 ms. Both the synchronous and asynchronous cases
split the vote before the change. With staggered timers, both elected
the first source in term 5 and transferred leadership to A in term 6.
Dropping the vote request between the sources still failed the leader
check in both cases.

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

All 16 focused tests passed four times under the race detector. Six
additional runs of the snapshot self-address test passed in both modes.
The full etcd engine race suite passed 941 top-level tests and skipped
16 power-cut or crash-child cases. Package lint reported zero issues.

## Additional regression coverage

The admission test holds the storage pipeline's bulk gate, waits for
the retry and then accepts one proposal. A successful result, wrapped
leadership loss and cancellation must each reach the caller without a
second handoff. The route check requires distinct node IDs and a
positive index before waiting for application on the follower.
With virtual time the gate stays closed through several retries. A
deadline during that wait must return without allocating a proposal.
Manual cancellation must also interrupt a paused retry with its own
cause. Cancellation after handoff must wake the caller even without a
reply. An owner refusal after handoff, including loss of leadership,
term or configuration changes and leadership transfer, is terminal.
Resume within one retry interval after lifting the pause or releasing a
full proposal budget. Check both the first retry and a later release
in virtual time. A shutdown while paused must surface the engine
closure on the next retry while the caller is still live.
