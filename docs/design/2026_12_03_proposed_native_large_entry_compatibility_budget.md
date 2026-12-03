# Native Large-Entry Compatibility Budget

## Evidence and Scope

The synchronous inflight-window candidate a799 and its test-only CI follow-up
f82 both failed the new exact-64-MiB wire case. f82 already placed that case in
the existing isolated native CI step. Its 9-MiB calibration was acknowledged
on both voters; the target returned UNKNOWN about five seconds later. No
intervening election appears in that CI log. This is consistent with caller
deadline exhaustion, but the hidden cause and parent context were not recorded.
It is not proof that all UNKNOWNs have that cause or that isolation solved it.

Local two-core runs overlapped the 9999-iteration WAL-heavy sequence and failed
with both the candidate and old zero-window setting. Some failures followed
elections. A profiled derivative showed substantial Pebble apply/write waits,
not a CPU-only diagnosis. After the other owned heavy test ended, the unchanged
two-core cases passed twice. All failed runs remain adverse evidence.

R14 original adoption still FAILED; hot was NOT RUN. R15 is unallocated.
This proposal changes no production behavior and does not claim a hot fix or
performance acceptance. The separately tested refill bound remains a candidate.

## Decision

Separate legal-size compatibility from a five-second large-value response
guarantee that the feature design never promised. Only inside
TestSyncInflightMessageTargets, use a finite 30-second caller budget for values
larger than 8 MiB, matching the existing native large-value acceptance budget.
Keep the original five-second caller budget for its small following entry.

Do not change Raft election/heartbeat settings, the transport timeout, any
per-operation receipt/native check, WAL sync, ordered apply or individual ACK.
All five-second catch-up and recovery waits remain unchanged. Normal held-Save,
revoked-ACK, term-transfer, no-fault and worker refill tests are unchanged.
No retry of an UNKNOWN mutation, synthetic ACK, scope reopening, payload
reduction, status reclassification, skipped test or weaker value assertion.

The exact 64-MiB envelope, custom 16-MiB message target, actual two-voter Match,
three-store byte equality and following-entry progress must still pass. A
caller failure remains a failure even if a later read finds the value. Log
parent context/cause classification before canceling the test context when a
write fails; this is diagnostic evidence, never a new error projection.

## Unchanged Adoption Gate

The original cmd/casbench and internal/casbenchmark sources, one-second deadline
from scheduled arrival for 1-KiB operations, calibration, ten paired windows,
zero UNKNOWN rule, p99/goodput criteria, history/final-head/identity checks and
three independent verifier hashes remain unchanged. A 30-second compatibility
success cannot satisfy any of those gates, nor be described as passing the old
five-second maximum-value case.

## Validation and Limits

Review and commit this design before changing the test. Require normal/race
maximum/custom/following-entry runs, unchanged revocation/error regressions,
latest-push review and actual CI with explicit isolated-case success. Preserve
the previous failed CI and local profiles separately. If the new caller budget
does not pass, inspect recorded cause/owner timings; do not keep increasing
budgets or discard failures. A genuine revocation must still produce UNKNOWN
or refusal, not an old-generation success. Full original primary/hot adoption
remains mandatory and separately reported.
