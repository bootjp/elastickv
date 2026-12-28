# Bound the V4 split test's dedicated timestamp reservation

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

In the protected V4 split test, reserveV4DedicatedTimestamp places a
mutating GetTimestamp call inside EventuallyWithT. Its callback can stay
in flight on the caller's five-minute context after the separate 15-second
timer expires. The poller also retries failed assertions on a successful
reply, so a later reservation can conceal an invalid timestamp or an
incorrect activation flag.

Two Linux race runs stopped at the Phase D poll with only "Condition never
satisfied". There was no completed callback error. The logs do not identify
the slow internal operation. A local trace measured 73 ms for cutover and
4,672 ms for the first Phase D reservation. The latter must negotiate with
peers, seal and prepare data groups, commit the floor and release the groups.
See the [centralized TSO design](2026_04_16_implemented_centralized_tso.md).

## Scope

- Keep the real bootstrap route and the designated caller and leader.
  Issue GetTimestamp synchronously with one context bound to the earlier
  of the parent deadline and the test budget. Use one 15-second interval
  for ordinary cutover and two for Phase D, covering both data-group
  preparation and the durable decision with release. Retries must not
  restart that clock.
- Keep retries for transient admission and routing failures. Stop on a
  terminal error, cancellation, an unhandled call or the first successful
  reply. Validate that reply immediately, including the timestamp, batch
  count, dedicated commit and both activation flags. Preserve the durable
  floor and leader term checks in the caller.
- Limit the change to the server test fixture. Keep production paths, the
  shared readiness timeout, the outer split deadline and unrelated tests
  unchanged.

## Validation

Use temporary test overlays to hold a genuine Phase D response until the
sixteenth second, to supply an invalid successful response, and to verify
parent cancellation. Run the real split test with race detection, the
server tests and lint. Keep failures in the transport distinguishable
from invalid reply contents.
