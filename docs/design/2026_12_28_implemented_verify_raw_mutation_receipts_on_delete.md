# Verify RawKV mutation receipts before and after deleting a key

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The three-node deletion test puts the same value twice, checks the
same RPC errors twice, and ignores the mutation responses. One lost
write is invisible when the other write stores identical bytes.
The key can disappear even if the server reports a failed delete or
omits its commit index.

The RawPut and RawDelete handlers return success with a positive applied
index. The existing tests in adapter/grpc_raw_ack_test.go cover the
rejection path when no index is available.

## Scope

- Keep the existing three-node gRPC test. Write two distinct values to
  one key and verify that each value is visible before the next mutation.
- Require a successful response and positive commit index for each put
  and the delete. Stop on RPC failure before inspecting a response.
- Read after deletion and check that the key is absent and that the
  response contains no stale value.
- Retain the direct RawKV calls and the existing cluster fixture in
  adapter/grpc_test.go. Use adapter/grpc_raw_ack_test.go to check
  the exact index forwarded by each handler with a known receipt.
  Do not change client retries, RPC handling, wire fields or storage.

## Validation

Use temporary overlays to omit a mutation receipt, suppress either put,
and return a stale value on a missing read. Compare the original and
revised test on each case. Exercise the real three-node test repeatedly,
the existing rejection cases, the adapter package with race detection,
and lint.

## Result

Each put now has a distinct value, a success flag, a positive commit
index and an immediate read. The delete gets the same receipt checks.
The final read must report absence with no residual value.

In temporary overlays, the old test passed when either put did not
apply, when a put or delete reported failure or index zero, and when
the missing read returned stale bytes. All seven variations were
detected by the updated test. The focused and package tests passed
with race detection.

## Additional regression coverage

In this single-group fixture, a later completed mutation must have a
higher applied index. Comparing each response with the preceding one
rejects a stale positive delete receipt as well as zero. Raft entries
can intervene, so the test allows gaps.

A timestamp also satisfies this ordering in some cases. Supply distinct
index and HLC values in both orders and check the exact index returned
by each handler. The indexes also check for lossy conversions. A missing
receipt or a zero index leaves the outcome indeterminate, even when the
coordinator supplies a nonzero timestamp. Check the public error detail
used by callers to decide when to reconcile. Pin the public domain
and reason independently and forbid replay after each receipt. Exercise
both ordinary and active handoff stores, since an active handoff can
retry a proven rejection. The receipt cases include even, odd and
high-bit-set indexes, up to the full unsigned range. Return each
receipt immediately and after one or two proven nonadmissions.
Only those prior refusals authorize another dispatch. A later success
cannot replace a missing receipt, even during an active migration.
With a live caller, an explicit unknown result, a bare route refusal
or a refusal mixed with an unknown result must also stop immediately.
Check both the first submission and submissions after proven refusals.

Bound all six RPCs in the live deletion test with one 30-second context
derived from the test context. A client waiting for a usable connection
must not consume the entire package timeout.

Check the mutation type, key and payload at every dispatch, including
those following a proven refusal. Pass two distinct transaction receipts
through the real single-group coordinator and both handlers so a swap
between timestamp and index cannot pass on ordering alone. Check zero
and full-width indexes here as well. When cancellation arrives during
a handoff redispatch, the new outcome supersedes the earlier refusal,
including when the new submission has no receipt. Both a canceled
submission and an explicit unknown outcome must leave the client with
an indeterminate result after the new attempt starts.
