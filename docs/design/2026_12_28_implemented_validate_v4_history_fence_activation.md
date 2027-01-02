# Validate both V4 history activation proposals

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

After restart, the protected split test sends two idempotent proposals
before publishing the migration route. The test performs both operations
inside an assertion poll. A rejected apply can disappear behind the next
attempt and a missing commit index is never examined. An overlay on the
fixture before #1801 accepted a bad response or a zero index on either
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
  An invalid reply or a returned apply rejection is terminal. Both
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

## Result

Replaced the per-attempt timer with the existing 15-second readiness
budget. Each data admission ends once, after an error or the second
acknowledgement. A revoked admission remains distinguishable from an
unrelated cancellation. An apply rejection returned by the proposer
cannot trigger a retry.

A temporary overlay showed that the prior poll accepted an invalid
response or a zero index at either step. The same four cases now stop
at the first invalid reply. A 1.1-second first proposal completed
without a restart. This early probe preceded the timeout change in #1801. Focused tests cover both missing results, stale
admission, the CAS proof, caller cancellation and the lifetime of each
operation. The protected split and the full server suite passed with
race detection.

## Additional regression coverage

An interruption at either proposal must release its admission. A deferred
fallback cancels it on panic or FailNow, while normal returns propagate
the result of finishing the operation. A worker exercises both panic
and the goroutine exit used by FailNow. The tests also cover
revocation after the final acknowledgement and cancellation with a live
parent at either stage. A pre-append version CAS refusal restarts both
steps with a fresh term and configuration proof. All four calls retain
one 15-second deadline when the parent has none.

The readiness loop also runs through a real admission revocation and
recovery of the same domain. A boolean response is rejected at either
step even though it does not implement the error interface. A recovered
domain with an unloaded catalog must wait before its first proposal.
The test publishes the catalog before the first retry, after a second
refusal, and near the end of a one-second caller budget.
A shorter caller deadline also interrupts the wait after a refusal.
With time left, the virtual clock verifies the retry delay after both
a leadership change and a version CAS refusal.
If the final response succeeds but admission expires before completion,
repeat both steps after recovery. A permanent payload error at either
step must reach the caller immediately. Preserve the failed stage and
cause alongside any concurrent parent cancellation. If only the
admission is revoked during the second proposal, a cancellation from
that proposal must restart the pair under the same readiness deadline.
Keep the last failed stage when cancellation and the retry timer
coincide. If the proposer delivers an apply rejection, it remains
terminal across a term change. The native engine can also discard a
receipt after losing leadership or admission. In that case the caller
can only observe the error and retry the idempotent pair.
A native denial carrying a stale handle permits a fresh admission.
A denial alone does not.

An unloaded catalog can recover. A closed arbiter or a latched fatal
failure cannot. Stop the readiness loop when the arbiter reports
permanent closure and preserve the underlying error, including when
the parent is canceled during a proposal or during the retry delay.
A fatal error during backoff can also leave the parent live. Once the
wait ends, check closure before starting another admission so that the
last proposal's stage and cause remain in the failure report.

Exercise the same quorum entry point as the protected split. A delivered
rejection at either step must stop before the first route activation
read, even when the proposer would accept another attempt. Use a virtual
clock to run each proposal for two seconds. The pair exceeds the
3.75-second attempt limit introduced in #1801. Both deadlines stay
at 15 seconds from entry, including a retry after a pre-append refusal.
The split fixture retains the lease renewal pause around Phase D.

An in-flight leadership transfer rejects proposals before append. Restart
the pair with a fresh admission on that refusal at either step. Classify
each attempt separately. After a temporary leader or CAS refusal, a new
apply rejection at either step must still prevent route publication.
The admission forwards a parent deadline as cancellation. Preserve the
deadline and stage when a proposal is interrupted, including when an
earlier parent deadline cuts the readiness window short.
