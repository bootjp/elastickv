# Bound standalone Redis reads with owner leases

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Scope

Issue #557 predates request-scoped snapshots. The current Redis handlers
obtain a committed timestamp through ReadRequest or a linearizable
fallback. Several standalone reads still skip the key owner's lease
before asking for that snapshot, and some calls pass the unbounded
server context. A global watermark cannot stand in for a per-key lease
decision. Retain the committed floor and the existing physical read
scope, including legacy encodings on other groups.

DynamoDB Query, Scan and TransactGetItems already have bounded lease
gates in dynamodb_lease.go. There is no BatchGetItem endpoint. This
change adds no API and leaves those paths intact.

## Command boundaries

Check the original command context and derive a timeout no longer than
redisDispatchTimeout. Preserve any earlier deadline, request carrier and
shutdown cancellation. After routing and argument checks, a lease error
ends the local read before snapshot selection or a value response.
Never accept a stale value, null, or zero as a fallback for that error.

- For direct hash, set, list, sorted-set, string existence, type, TTL,
  HyperLogLog and stream reads, lease the Redis logical route key before
  selecting the read timestamp. Keep the physical probes and issued
  snapshot unchanged. Do not apply this to writes that share helpers.
- The read-only Lua compatibility handlers such as LLEN and ZSCORE also
  need a keyed lease before the timed Lua snapshot. Keep its existing
  checks on expiration and applied positions. A cardinality handler
  already leased before checking metadata must not repeat that lease
  when falling back to a legacy blob.
- For EXISTS, PFCOUNT and XREAD, deduplicate route keys by resolved
  group where possible. Check all affected groups before consuming any
  partial result. Do not create an unbounded goroutine per argument.
  No lease crosses a blocking XREAD wait. Dollar resolution, polling
  attempts and the final type check retain their individual contexts
  and short-lived pins. Respect the protocol's BLOCK timeout.
- For KEYS, SCAN and DBSIZE, lease all data groups on the executing
  node before either an indexed scan or a legacy enumeration. Retain
  existing leadership validation and forwarding.
- Keep GET's existing keyed check and LRANGE's two checks around its
  pinned timestamp and route validation. Do not add checks around
  MULTI/EXEC, arbitrary scripts or mutation plans.

## Accounting and cost

Use the existing coordinator lease helpers and their linearizable
fallback. The ordinary key lease also records a hot-key read. These
commands already record per-user-key observations, including each
blocking poll and the distinction between ingress and forwarding.
Mark just the new lease probes as already accounted for in the two
built-in coordinators, with a context scoped to the probe. The actual
read observations and lease hit/miss metrics must remain unchanged.
Do not suppress later calls on the command context.

A warm lease adds a local check per routed group. A miss may require a
leader round trip in addition to the existing snapshot fence. The
latter is still needed for timestamp issuance and physical coverage.
No persistence, routing rule, election timeout or lease duration changes.
Rollback is a binary replacement.

## Verification

Use table-driven direct commands and inject a lease refusal. Assert
the correct key or all-group path, bounded deadline, and no successful
response or snapshot on refusal. Cover successful lease-before-snapshot
ordering, shared and distinct groups, earlier cancellation, follower
forwarding, encoded keys, Lua fallbacks, XREAD repeated polls and
observation counts. Benchmark single-key and multi-key hot checks.
Run the affected adapter and coordinator suites under the race detector,
lint, and run the full scheduled Jepsen stress workflow on the PR head.
