# Bound the V4 split test's dedicated timestamp reservation

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The protected V4 split test used EventuallyWithT for a mutating
GetTimestamp call. Before #1801, a callback could still be in flight
on the five-minute parent after the 15-second poll expired. The new
attempt limit in #1801 bounds that call. However, polling still retries
assertion failures on successful replies. A second reservation can then
conceal an invalid timestamp or activation flag.

Two Linux race runs stopped at the Phase D poll with only "Condition never
satisfied". There was no completed callback error. The logs do not identify
the slow internal operation. A local trace measured 73 ms for cutover and
4,672 ms for the first Phase D reservation. The latter must negotiate with
peers, seal and prepare data groups, commit the floor and release the groups.
See the [centralized TSO design](2026_04_16_implemented_centralized_tso.md).

## Scope

- Keep the real bootstrap route and the designated caller and leader.
  Issue GetTimestamp synchronously. Ordinary cutover has a single
  15-second budget and fails on its first timeout. Phase D retains
  the window in #1801 for three slow quorum operations. Its total
  is 3 × (15 seconds + 100 milliseconds) + 1 second, or 46.3 seconds.
  Clamp each RPC to 15 seconds, the time left in that shared budget
  and the parent deadline. Cancel its context before retrying. Never
  extend the total budget or retry a successful but late response.
  Keep the follower cutover barrier before Phase D and include the
  caller, leader, phase, elapsed time and leader state on failure.
- Keep retries for transient admission and routing failures. Stop on a
  terminal error, cancellation, an unhandled call or the first successful
  reply. Validate that reply immediately, including the timestamp, batch
  count, dedicated commit and both activation flags. Preserve the durable
  floor and leader term checks in the caller.
- Limit the change to the server test fixture. Keep production paths, the
  shared readiness timeout, the outer split deadline and unrelated tests
  unchanged.

## Validation

Use a virtual clock to hold two calls until their deadlines, then
complete the third after 14.5 seconds. Confirm that repeated stalls
leave only one second on the fourth call, or less when the parent
expires first. Supply a malformed first success and verify that the
fixture fails without issuing another request. Run the real split test
with race detection, the server tests and lint.

## Initial experiments before #1801

The old fixture accepted an invalid first success followed by a valid
reply. The updated test rejected each malformed response on the first
call. During an initial race run, cutover returned a gRPC cancellation
after the leadership step. The final version retries this error only while
the caller is live. Parent cancellation and terminal errors still stop
the test.

With a local test overlay, the old poll expired after 15 seconds while
a valid, committed Phase D reply was held. The race-enabled split test
then accepted a reply held until 16 seconds at both initial activation
and leader revalidation. Both floor checks remain in place. A separate
probe checked a fixed deadline across transient errors for ordinary
cutover, Phase D and an earlier parent deadline, three runs each.
The server package passed with race detection and lint. These experiments
reproduce the polling failure without establishing what slowed either
CI run. The merged fixture caps every individual RPC at 15 seconds.
A sequence of calls can still succeed at second 16 if the overall
budget allows it.

## Reply and retry checks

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
entry point to check the actual request and the effective deadline of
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
and Phase D state before each RPC. The sample prevents an old reply
from validating itself against its own earlier window after a leader
change. A new marker must strictly exceed the last allocation observed
before Phase D so legacy lock resolution has at least one timestamp
available. Retain that check if a failed call applied just the marker.
For an unambiguous first activation, the previous floor must equal the
new marker and the timestamp must be its immediate successor.
After a disconnect, the first attempt may apply just its marker between
the retry's sample and the leader's read barrier. In that case the
allocator can already use its active clock. Allow the timestamp to jump,
but still validate the whole reply and reject an intervening window. A lost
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
attempt, keep the original error and do not issue that attempt. Keep
checking against the first interrupted call across subsequent refusals.
If the parent ends after another refusal, keep the interruption, last
refusal and parent error together, including during generation lookup.
A refusal proves only that its own request did not append. Conversely,
an allocation that predates the disconnect is already part of its
baseline. Comparing observed ends cannot exclude an entry still in
flight at the latest sample. An explicit lost proposal receipt stays
terminal even before its entry becomes visible. Test disconnects on the
first and later attempts so a stale admission cannot mask a later loss.

An earlier request can apply while a successful retry is already running.
If a disconnect remains unresolved, compare the reply's previous floor
with the pre-disconnect allocation, the validated Phase D marker and
the data commits observed before the initial cutover. The group-zero
snapshot holds 42 even when the data groups already contain much newer
commits. Before the first RPC, take the maximum of the data-store commit
times across all peers, excluding group zero. Require the catalog and
target stores at every peer and check that the seeded data is newer
than the legacy TSO reservation even without an interruption. Reject
an unsampled owner before dispatching the initial RPC. Use
this pre-existing data floor only to check that
first cutover reply, never as a substitute for the allocator's leader
fences. Keep the separate TSO sample unchanged across interruptions.
An intervening allocation observed before a retry still blocks dispatch.
A previous floor above all three bounds makes the outcome ambiguous. Fail the split
test with the original interruption even though the retry succeeded.
This conservative check can also reject an unrelated higher term floor.
A new marker alone, a jump in the issued HLC or a later allocation
observed after issuance does not establish an intervening window.
This check reports ambiguity. It cannot undo a committed reservation
or prove exactly-once issuance when the reply shows no such advance.

For an obsolete session hello, retry the local handshake only if the
caller has published a newer generation. Sample the generation again
on each attempt. Recheck the deadline after sampling because reading the
session generation can wait for the owner lock. The deadline limits
dispatch and acceptance of replies. It cannot preempt a synchronous
owner lookup or force an RPC that ignores cancellation to return.
Wait for the lookup to finish in the caller, including after a denial,
and fail if the deadline has passed. Do not leave a lookup or a mutating
RPC running in a detached goroutine. Sample the allocation after the
lookup so an entry applied while the lock was held stops a second
dispatch. An interrupted call with an unchanged legacy allocation
can still retry under the same deadline.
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
When a floor probe fails, a missing Raft engine, missing local store or
unexpected read-fence error is terminal. An election with no known
leader and an explicit leadership transfer remain retryable. All can
carry the same unavailable-floor status. Check real shard diagnostics
in both modes and verify cancellation reaches an in-flight request.

During floor discovery a wrong-group or unfenced watermark reports both
an unavailable floor and a protocol violation. Stop on that violation.
When a watermark read fails, check the embedded peer refusal before
retrying an unavailable floor. A timeout remains terminal on ordinary
cutover even if the outer status is Unavailable and the deadline is
only present in the embedded peer error. A local leader can also
report a ReadIndex timeout as text inside the unavailable floor,
including a native admission denial if the peer lock outlives the read.
Exercise this path through the shard store and distinguish it from
a leadership transfer. Phase D may retry a read timeout while
the caller is live. Malformed requests stay terminal.

Membership inspection can be canceled on the receiver while the caller
still has time. Retry that Phase D inspection and transient admission
refusals from remote evidence peers. An empty membership with no error
is terminal.

The split fixture pauses lease renewal throughout the first cutover and
Phase D activation. Waiting alone cannot refresh an expired physical
ceiling during this interval. A reservation refused before issuance
can retry within the remaining budget, but must fail if the ceiling
stays expired. Renewal resumes before the later leader revalidation.
The virtual-clock stall cases test the RPC budget, not the availability
of a live clock lease after two stalled calls.

At each attempt, check for an allocation committed before a lost
reply. A later success must never conceal it, even if an earlier
attempt ended with a definite refusal. Check the first successful
reply after a refusal as strictly as an immediate success.

A local attempt deadline can precede a late commit. Apply it halfway
through backoff and check that the next request is suppressed. A
confirmed refusal before append is different. After an intervening
allocation the retry must both accept a fresh window and reject a
replay of the intervening one.
