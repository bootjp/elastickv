# Bounded Protected Follower Append Batching

Author: bootjp

Status: Implemented for recognized, plaintext CAS entries. Native-path regressions,
latest-head reviews, CI and hosted stress pass at `d09c8ddde8`. Its full combined
code/storage performance trial aborts on unknowns in the first fresh-control
warmup, before the CAS arm. It supplies no accepted performance result. This
does not enable CAS or override its failed primary adoption gate.

## Motivation

An index-correlated diagnostic on source `7196894fa5` identified a 643 ms
proposal wait. The first usable follower ACK followed a 640 ms required Raft
WAL sync. The other follower was already blocked by an older 1,209 ms WAL sync
and 292 ms FSM apply. The former follower then saved queued appends individually.
Independent 4 KiB appends reproduced 672 ms and 1,408 ms fdatasync maxima on
the two follower VMs with Elastickv stopped. Batching cannot remove an already
running sync or identify the physical device's reason for that delay.

The narrow opportunity is to reduce subsequent entry-bearing WAL Saves while
catching up. Do not skip durability, dispatch ACKs early, change unknown outcomes,
or activate the separate asynchronous storage prototype to obtain a pass.

## Owner Scheduling

Only the existing synchronous owner groups already-waiting normal protected
messages before obtaining its next Ready. There is no batching timer or new
goroutine. A singleton takes the existing immediate path. Each grouped message
passes its own native admission and receipt revocation scope before RawNode.Step.
No scope is held across messages, persistence, FSM apply or outbound dispatch.
Batching requires an installed native admission arbiter as well as sealed peer
receipts; a receipt alone cannot opt an unprotected runtime into batching.

Eligibility requires a stable follower, the same current leader and term,
commit equal to the completely applied prefix, no pending configuration change
or snapshot transition, and no outstanding Ready at batch start. Append entries
must strictly extend the known last index and term; retransmission, overwrite,
gaps and noncurrent entry terms retain single-message scheduling. All messages
retain the first receipt's generation, unchanged commit and configuration.

Before starting, inspect the already-persisted but uncommitted suffix too. It
must contain only recognized current-term data entries, with inspection limited
to 64 entries and 128 KiB. An earlier uncommitted control, unknown command or
encrypted entry disables batching. Missing, compacted, larger or inconsistent
suffixes fall back without advancing or altering the log. This check prevents
an authority barrier already in the WAL from being hidden ahead of the batch.

An optional, pure FSM classifier recognizes the exact cleartext payload.
The initial KV implementation accepts only fully decoded supported CAS frames
with valid standalone shape and no unknown request/mutation fields. Ordinary
1PC, HLC grants, activation, migration, encryption and other control payloads
remain single-message. Entries past the applied encryption cutover are not
classified or decrypted for batching. Unknown FSMs opt out. This changes no wire
or persisted format and introduces no new authority or capability grant.

CAS metadata is decoded only after declared field sizes are bounded by both
`math.MaxInt` and the remaining reader bytes, before allocation. All four field
decoder callers return immediately on truncation, so none relies on consuming
the remaining input on failure. Existing field-specific errors are preserved.
Legacy V1 apply/read decoding still tolerates trailing bytes; only this scheduling
classifier requires exact V1 consumption. V2 already rejects trailing data.

Stop before an uncertain payload, control entry, commit advance, term/leader or
configuration change, snapshot or byte/entry limit. Yield when priority steps,
reads, admin work, snapshot results, dispatch reports, ticks or close are pending.
Admission failure terminates the batch without consuming later requests.

Reads/admin requests use unbuffered channels, and synchronous Go ticker channels
also report length zero when ready. A nonblocking select captures at most one
local event rather than inspecting those lengths. The owner services it through
the original handler only after draining Ready, rechecking context/admission.
Failure/leadership loss completes a captured API waiter even though it has not
entered the ordinary pending map yet. Shutdown releases deferred inputs; a
leadership change alone does not discard a captured Tick.

## Bounds And FIFO

A batch contains at most 32 messages, 64 entries and 128 KiB of protobuf-encoded
message bytes. Payloads are borrowed from the existing owned inbound messages;
the classifier may allocate bounded decode state but retains no payload.

When reading the next normal message reveals a boundary, the owner defers that
one message until after the current Ready drains. It precedes all later normal
messages, while existing priority processing still takes precedence. Reserve
one slot from the normal protected channel for this deferred message, so the
old channel-plus-owner request-count bound does not grow. A deferred boundary
retains the existing inbound RPC size limit, not the batch's smaller byte limit.

## Durability And Recovery

The ordinary Ready drain remains unchanged: persist the complete entries and
HardState, apply committed work in order, reconcile protected authority, dispatch
responses, then Advance. An append ACK can cover persisted but uncommitted data;
it is not a public CAS receipt. Public success still requires quorum commit,
matching proposal ID/digest, durable local FSM apply and result admission.

Every caller of `handleStepWithAdmission` and `handleProtectedStep` was audited.
Their new boolean reports only an error-free admitted Step, not append acceptance,
WAL durability or client success. Existing callers ignore it; the batching loop
uses false solely to stop after a failed admission or Step. Existing fatal/error
classification and snapshot cleanup remain unchanged.

Protected-session native tests queue multiple independent appends, pause the
real WAL Save, verify no ACK escapes, then reopen the WAL and recover the original
indexes and distinct payloads. A pre-write Save failure emits no ACK and recovers
no new entries. A post-write error may recover the durable suffix but still
must emit no ACK. Neither error is proof of a definitive client noncommit.
Boundary tests cover commit/term, membership, unknown/control/encrypted payloads,
aggregate message/entry/byte limits, singleton/unknown-FSM fallback, authority
revocation between individual Steps, priority work, and deferred FIFO order.

## Measurement Gate

Instrumented results identify `adaptive-precheck-key-admission-follower-batch`.
The explicit apply-only diagnostic also disables this batching classifier in
its build overlay; it does not silently retain the new CAS scheduling hint.
`raft_wal_entry_save_attempts` counts entry-bearing Save attempts, not successful
physical device flushes. Record failures and distinguish commit-only HardState
updates. Preserve all earlier primary failures and the passing hot-key result.
New trials retain the original workload, calibration, deadlines, retries and
paired numeric gates. Storage placement changes are separate interventions,
not proof that batching alone removes physical storage latency.
