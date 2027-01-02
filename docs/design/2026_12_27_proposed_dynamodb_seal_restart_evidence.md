# DynamoDB seal evidence across a three-member restart

Status: Proposed
Author: bootjp
Date: 2026-12-27

This is one acceptance item from
[#1330](https://github.com/bootjp/elastickv/issues/1330). The parent
[seal design](2026_10_11_partial_dynamodb_snapshot_seal.md) remains partial.

## Why

The encrypted incident lost an acknowledged append during six leadership
changes. A later restart also failed after log compaction. Today the CI
restart comparison takes its baseline through node 1 only. If the same
append is absent both before and after restart, equal scans alone can pass.
The append history is checked separately and may have no read of that key
after the final write. A snapshot after encryption bootstrap can also
predate the seal workload.

## Decisions

Keep the existing local, three-process workflow with the same data
directories and sidecars, a 20-entry snapshot interval, preceding append
traffic, a fresh table and no DynamoDB HTTP leader map. Run both encryption
modes. Do not change server code, the client retry policy or the scheduled
fault matrix.

1. Record each member's commit index just before the seal run. Require all
   three snapshots captured before shutdown to exceed the greatest starting
   commit and their individual sidecar floor. Preserve the existing encrypted
   sidecar checks. This shows snapshot progress during the test window.
   It does not establish a particular physical truncation point or prove
   that all writes are inside a snapshot. Restart must also recover the tail.
2. Give the acceptance workload enough time for at least six verified
   leadership transfers. Retain the stock append, conditional and transfer
   checkers. A missing, invalid, unknown or insufficient verdict blocks
   acceptance. Check the transfer count independently against the history.
   Have the running Jepsen checker record its total input event count in
   the results. Require that count and consecutive zero-based indexes in
   the saved EDN. This catches even a missing final pair of complete forms.
   Retain the history, results and source revision.
3. After writes stop, take complete paginated consistent scans through
   **each** of the three HTTP endpoints both before and after restart.
   Check every page and cursor. Preserve the existing baseline artifact
   name for consumers. Compare sorted rows without reordering any list.
   A successful scan is endpoint evidence. It may use a remote leader
   and does not certify a local physical replica.
4. Add a small offline Jepsen verifier. Read this run's EDN history and
   results using data readers, and the six scans as DynamoDB JSON lines.
   Match each client's transaction completions with its invocations.
   The fresh-table append generator uniquely identifies every write by
   its key and integer token. Require nonempty acknowledged writes, reject
   duplicate identities, missing or repeated list entries, malformed rows,
   unknown entries, and entries from definite failures. An indeterminate
   transaction may be wholly visible or absent. Partial effects fail.
   Keep such operations separate from acknowledgements. Multiple appends
   by one transaction to the same key must form a contiguous subsequence
   in program order. Check all six
   scans against a single validated baseline, and report counts only.
   Elle remains responsible for ordering in the history.
5. Publish counts, indexes, the six scan artifacts and the run identity
   alongside the current history. A missing input, truncated history,
   inconsistent capture, failed transfer or unavailable member fails
   the check. A prior success cannot stand in for this execution.

## Validation

- Exercise equal scans missing the final acknowledgement, inconsistent
  pre-restart endpoints, reordered lists, duplicate keys, indeterminate
  outcomes, missing evidence, stalled pagination and stale snapshots.
  Delete an entire final invocation and completion pair, remove the same
  write from all scans and require a failure on the recorded event count.
  Cover positive multi-page and multi-append transactions. Use temporary
  fixtures and the real scan script with local test doubles.
- Replay retained histories from earlier runs for format compatibility,
  clearly distinguishing them from new six-scan evidence. Run the root
  Jepsen tests, shell and workflow lint, two same-revision encrypted and
  plaintext workflow executions, and the full scheduled stress workflow.
- Keep the parent design open. These checks exercise a bounded local
  cluster. Longer operational trials, production performance acceptance
  and causal attribution of the historical failures remain outside scope.
