# Acknowledged Append Failure Feedback

Status: implemented in the experimental branch; performance adoption pending.
Extends the dispatch-overload feedback design without changing its heartbeat
rules, storage format, or durability boundary.

## Problem and Reproduction

A transport failure or local drop can be delivered to the owner after a later
retransmission has durably reached the follower and its response has advanced
the leader's acknowledged prefix. Unconditionally reporting that older failure
as unreachable changes Replicate to Probe, empties its inflight window, and
allows another copy of an already queued suffix into the FIFO.

Real RawNode regressions reproduce both a local drop and a delayed gRPC failure.
Before the fix they observe unchanged Match but a Replicate-to-Probe transition,
Next moving backwards, and duplicate suffix entries. This is an independently
reproduced amplification bug, not proof that it explains all performance misses.

## Decision

Both failure-report producers capture only the original nonempty data Append's
term and final contiguous entry index. They retain no message payload, receipt,
or positive authorization decision. The range must be locally sourced, have a
distinct nonzero destination, contain no snapshot side payload, and have valid
predecessor and entry indexes and nondecreasing nonzero entry terms no greater
than the message term. Unknown or malformed ranges use the existing fallback.

On the RawNode owner, inside the existing native scope, suppress unreachable
feedback only when the current node is leader in the original term and the
current destination progress has Match at or beyond the entire original range.
Next, inflights, queued messages, and predicted progress are not acknowledgments.
A later-term report remains conservative even when Match happens to cover it.

The check neither retires queued messages nor advances Match or commit. A real
unacknowledged suffix still takes the ordinary recovery path. Snapshot outcome
reporting remains unchanged. Drop and error counters increment before the report
is processed, including when obsolete feedback is subsequently suppressed.

## Authority and Durability

The report is local transport feedback, not a peer response or a client write.
It must enter the existing native callback; a denial is not bypassed by an
early acknowledged-range check. Engine shutdown also prevents a selected local
Append report from mutating progress after shutdown wins before delivery.

The authority for Match comes from separately admitted inbound responses. A
protected response must pass its captured receipt and current native session
generation at owner delivery before it can affect RawNode. Tests use a real
session owner, arbiter, transport ingress, and follower-generated response.
Receipt revocation and generation suspension prevent that response from
advancing Match; an old response is also denied after forced numeric-ID reuse.
Protected membership policy rejects actual lifetime-ID reuse. Unprotected Raft
continues to require lifetime-unique IDs, as required by the Raft implementation.

WithNative is also an internal serialization/observation primitive. A background
nil-request callback is not a client-operation capability: arbiter Suspend,
Close, or LatchFatal alone is not a blanket veto on such callbacks. This change
does not redefine that API. Its local-owner denial and shutdown tests are
separate from the production peer receipt/generation revocation tests.

No persistence, FSM application, response payload, or outcome classification
changes. WAL synchronization, ordered apply, and ACK retain their existing
boundaries. Unknown outcomes are never converted into definitive mismatches.
The earlier snapshot durability proof does not establish this feedback rule or
verify the Go implementation of peer admission.

## Validation and Adoption

Regression coverage includes delayed real RPC failure, local drop, a later
same-term ACK, changed term, membership replacement, malformed ranges, zero/self
destinations, partial acknowledgment, full report queue, and genuine lost-suffix
recovery without another proposal or election. Progress and the original FIFO
are checked, not just eventual applied state.

The preceding candidate's original R10 adoption cells both failed: primary had
2,309 unknown outcomes and hot had 684 in their first Fresh measurement. R11 is
a separate retained-process diagnostic, not an adoption retry: at primary 217/s
it recorded 25,957 successes and 83 unknowns out of 26,040 scheduled requests.
The leader and one follower had complete actual-sync accounting; the other
follower's capture has diagnostic/conservation errors and remains incomplete.
One-second role samples and bounded cross-host clock comparisons do not prove
the exact blocking dependency. No snapshot or disk-sync root cause is asserted
from these observations alone.

The same original calibration, workloads, deadlines, thresholds, alternating
pairs, history checks, and independent hot cell must pass on the integrated
candidate. Partial windows, diagnostics, normal review, and CI do not substitute
for that adoption gate. The feature remains disabled by default.
