# Bound the V4 split test's dedicated timestamp reservation

Status: Implemented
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

## Result

The old fixture accepted an invalid first success followed by a valid
reply. The updated test rejected each malformed response on the first
call. During an initial race run, cutover returned a gRPC cancellation
after the leadership step. The final version retries this error only while
the caller is live. Parent cancellation and terminal errors still stop
the test.

With a local test overlay, the old poll expired after 15 seconds while
a valid, committed Phase D reply was held. The race-enabled split test
now accepts a reply held until 16 seconds at both initial activation
and leader revalidation. Both floor checks remain in place. A separate
probe checked a fixed deadline across transient errors for ordinary
cutover, Phase D and an earlier parent deadline, three runs each.
The server package passed with race detection and lint. These experiments
reproduce the polling failure without establishing what slowed either
CI run.

A positive timestamp alone also let replies at or below the Phase D
floor pass. The test now checks the strict lower bound from section 7.4
of the centralized TSO design. Before activation the floor is zero.
The same two replies failed on the first call with this check in place.
A table test keeps a missing activation gate and an invalid allocation
window outside the retry policy.

## Additional regression coverage

A remote Phase D evidence inspection has a separate five-second
deadline. Retry that inner timeout only in Phase D while the caller
still has time. A completed caller, unhandled call, terminal error
or malformed success stops immediately. Validate a zero floor before
Phase D and a positive floor after activation.

The controlled bootstrap route uses the split fixture's reservation
entry point to check the actual request and the shared deadline during
each call. Phase D succeeds at virtual second 16 after either two or
three five-second inspection timeouts. With three timeouts the fourth
call must start after second 15. The inner deadlines include group and
allocator context at initial activation and active-term recovery.
Other cases cover cutover and a shorter
parent deadline without wall-clock tolerances.
The tests also exercise wrapped local admission errors and verify
that a later success cannot hide the first invalid reply. An omitted
count, a declined call without an error and an otherwise successful
reply arriving at the reservation deadline are terminal. A malformed
reply must also fail the outer split helper. Ordinary cutover returns a
zero floor on success, so the returned floor alone cannot signal failure.

The receiver may return a plain admission refusal as gRPC Unknown.
A missing data leader during inspection also shares FailedPrecondition
with a missing activation gate. Match the known admission and leader
messages on their respective statuses, leaving unrelated refusals
terminal. These checks are local to the split test. They depend on
the current transport descriptions and require no wire format changes.
For a leader failure outside a proposal, the cause at the end of the
first line remains the same across active-term recovery and group
annotations. A shorter parent deadline must also interrupt backoff.
Check the deadline before and after each call even if the timer has yet
to publish cancellation. A result lost at admission revalidation has an
unknown outcome and cannot be retried as a stale refusal. Both calls
must confirm cutover and return timestamps above the previous allocation
and the applicable Phase D floor. Sample the applied allocation floor
before issuing each RPC. After a leader change this prevents a stale
reply from validating itself against its own earlier window. A lost
result remains terminal when the receiver sends only its gRPC status.
A mutating proposal can enter the log before cancellation, a leadership
change or failure of native result validation. Even a leader refusal
on the first line can hide this loss. For all four proposal stages,
retry only a known rejection before append. The tests apply the first
window and offer a second valid window to detect any replay. A lost
read barrier still permits another attempt. The protected group's dynamic
proposal wrapper can also precede a native admission refusal. Match that
prefix before testing the precise cause. A native admission denial proves
the append action never ran. With that marker, retry an explicit receiver
cancellation or a Phase D inner timeout. Keep the same failures terminal
when a mutating proposal has no such proof.

The final leader check runs after the allocation commits. Its failure
can look identical to a refusal before issuance. The split fixture issues
one reservation at a time. If an RPC fails and the owner's allocation end
has advanced during the call, keep the failure. Even an unrelated advance
in that interval would make the outcome ambiguous. After a definite
refusal, an allocation during backoff supplies the next lower bound.
A disconnect, cancellation or timeout without an allocator response can
return before the log entry applies. If the end advances before the next
attempt, keep the original error and do not issue that attempt. This
compares the two observed ends and cannot exclude an entry that is still
in flight at the second sample. An explicit lost proposal receipt stays
terminal even before its entry becomes visible. Test disconnects on the
first and later attempts so a stale admission cannot mask a later loss.

For an obsolete session hello, retry the local handshake only if the
caller has published a newer generation. Sample the generation again
on each attempt. Recheck the deadline after sampling because reading the
session generation can wait for the owner lock. An interrupted call with
an unchanged legacy allocation can still retry under the same deadline.
A stable local denial, a wire permission error and an
unknown outcome all remain terminal, even after a successful rotation.

Check each successful reply against the leader's applied allocation end
after that RPC and its durable activation markers. A subsequent allocation
may have advanced the end. A timestamp beyond it has no durable backing.
Refresh the lower bound after each refusal, since another reservation
can commit during the retry interval. Limit that wait to the remaining
time even while the parent timer is still delivering cancellation.
Explicit parent cancellation also interrupts the first or a later wait,
even when the parent has no deadline.
Both activation steps use the ordinary version-zero window. Reject any
physical-band metadata in their replies.

Treat a committed proposal with a missing applied marker as terminal.
The RPC layer reports this invariant failure as Unavailable for cutover,
pending Phase D and Phase D itself. A second reservation could hide the
missing marker. Keep ordinary transport interruptions retryable.

The same status can carry invalid prepare metadata or a missing control
receipt. When the dedicated allocator reports a failure, retry only a
known temporary refusal or a peer connection failure. Preserve unknown
allocator failures on the first call.

Capability checks embed peer errors in a protocol error. Distinguish a
temporary probe refusal from a peer that actually lacks the protocol.
During floor discovery a wrong-group or unfenced watermark reports both
an unavailable floor and a protocol violation. Stop on that violation.
When a watermark read fails, check the embedded peer refusal before
retrying an unavailable floor. Malformed requests stay terminal.

Membership inspection can be canceled on the receiver while the caller
still has time. Retry that Phase D inspection and transient admission
refusals from remote evidence peers. An empty membership with no error
is terminal. A reservation refused before issuance because its local
clock lease expired may retry while the split fixture renews the lease.
