# Check acknowledged writes in hosted recovery reads

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

The hosted fault checker requires a completed heal and a successful read
of every touched key through each endpoint. Those reads can contain stale
data even when all endpoints agree. In #1653 one successful EXEC lost two
appends. In #1584 all three reads of register 69 returned the previous
value. The consistency checkers rejected those histories but the coverage
check alone does not identify which acknowledgements disagree with which
endpoints. Preserve both failure shapes as small regressions.

## Decisions

Extend the hosted recovery check for Redis list append and gRPC RawKV.
Keep the existing fault, key and endpoint coverage gates and compose with
the unchanged Elle, EXEC and register checkers. A local match cannot
promote an unknown or invalid consistency result. Do not change scheduling,
retry policy, the server or ordinary runs.

* The append generator issues unique tokens per key. For each successful
  append require exactly one occurrence in every successful post-heal
  final read of its key. Check each recorded one-based RPUSH length
  against that position, including nonadjacent slots of one EXEC. A
  timed-out command can have committed. Its presence alone is allowed.
* For a register use history order, pairing invocations and replies by
  process. Require the value of a successful write only when it began
  after all other successful writes to the key had finished and completed
  before the final read phase. A subsequent, overlapping, pending or
  indeterminate write may change the answer. Report keys without a
  provable last write separately. A definite failed write cannot replace
  a successful one. Never infer order from a token or a node's clock.
* Check individual successful final observations, including rotated keys.
  Report counts and a bounded sample of disagreements with endpoint, key
  and event references. Do not copy list payloads, register contents or
  exception details into the report. Index observations by key to avoid
  scanning the full history for each observation.

## Verification and rollback

Exercise the two recorded failure shapes, a single stale endpoint, missing
and duplicated appends, wrong EXEC positions, out-of-order register values,
ambiguous operations and unrelated adapters. Replay the archived #1653
history and compare fresh hosted stress artifacts with the unchanged
consistency results. Run the Jepsen suite and scheduled stress jobs.
A failure identifies a client-visible disagreement without attributing it
to a server layer. Revert the checker and its tests to roll back.
