# Check the values of individual proxy transaction replies

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The parsed reply test uses "OK" for the SET status and the stored
value. That is an important check of RESP simple strings versus bulk
strings. It cannot tell which element supplied the value.

The Redis integration test discards the queued SET and GET results.
Its GET after EXEC only establishes the final state. In temporary
overlays each test passed when the proxy copied the SET reply over
the GET result or the GET result over the SET reply.

## Scope

- Retain the status-like "OK" payload in the parsed reply test. Add
  a distinct payload so that a value taken from the other element
  fails in ordinary package tests without an external Redis service.
- Keep the live Redis transaction and check each result returned by
  EXEC. Require an OK status for SET and the stored bytes for GET.
  Keep the separate read after commit. Register cleanup before the
  assertions so a failure does not leave the temporary key behind.
- Change only proxy/resp_compat_test.go and proxy/integration_test.go.
  Keep the existing Redis fixture and command sequence. Do not change
  proxy behavior, RESP handling, Redis deployment or CI configuration.

## Validation

Use the same two local overlays on both versions. Each incorrect
reply must fail both tests with a real primary. Run all proxy tests
with race detection and temporary loopback Redis instances. Check
that the parsed reply test also runs without Redis and run lint.

## Initial results before the read-before-write cases

The parsed test now checks both a status-like value and distinct
data. The live test validates the SET status and GET value from EXEC
before its independent read. Key cleanup runs before proxy shutdown
even when a check fails.

With temporary overlays, copying either reply into the other slot
failed both tests. The original tests passed with either fault.
All 176 proxy tests passed with race detection and two loopback
Redis instances, including all five integration tests. The two
parsed transaction tests also passed five times each after the
instances were stopped. Lint passed.

## Additional regression coverage

Both original sequences end in GET. An implementation that takes the last
EXEC result for every GET still passes them. The parsed cases now also
read before writing and read on both sides of a write. The first value
must remain the old bulk string. A SET, GET, SET, GET case checks the
intermediate read independently of the first and last elements. The
live Redis sequence stays unchanged. With a conditional second SET,
the existing key makes SET NX return null and the last GET must
still return the original bytes. This distinguishes both SET slots.

The three parsed transaction tests, detached-session test and live Redis
transaction passed with race detection. Forcing all GETs or just the
noninitial GETs to read the final result failed the order check.
