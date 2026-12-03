# Dispatch Overload Feedback

Status: Implemented candidate. Integrated verification and performance acceptance pending.

## Failed Candidate

The original performance campaign for `a86a8494ef` calibrated the primary fresh
control at 296 operations/s and froze 236 operations/s using the unchanged 80%
rule. Six complete alternating pairs had no unknown outcomes, deadline misses
or unsent operations. Their CAS/fresh p99 ratios were approximately 0.806,
0.717, 0.906, 0.823, 0.968 and 7.978. The ninth-order upper ratio could therefore
no longer satisfy the primary limit of 0.90, regardless of later pairs.

Pair 06 fresh warmup also had no unknown outcomes. Its measurement then returned
26,925 successes and 1,395 unknowns out of 28,320 scheduled operations, including
696 deadline misses and no unsent operations. The following confirmation timed
out. This unexpected error stopped the campaign; the independent hot cell did
not run. Neither the six successful prefixes nor review and CI success override
this failed performance result.

The first unknown had an Unavailable result after about 4 ms in its first
attempt, with about 87 ms between scheduled arrival and send. Thus this failure
is not solely operations that waited in the worker queue for the entire one
second. No unissued or ambiguous operation is reclassified by this design.

Independent reconstruction validated calibration and 431,880 acknowledged
updates in the 25 complete decision windows before the first unknown window.
There is no complete-campaign or final-head validation claim.

The final observations report n1 as leader in term 4. After the workload, all three voters were caught
up to within eight applied entries and their owner loops were idle. Leader n1
recorded 261,229 outbound drops, with sampled MsgApp drops specifically to n2.
Follower n2 recorded 280,960 inbound-queue-full events and about 2.7 million
successful local stream sends over approximately 82 minutes. Heartbeat rejection
from n2 began during calibration. These are different counters, not matched
send/receive events; a stream send does not establish remote Step or durability.
There is no per-allocation attribution for the roughly 3 GB leader heap.

All histories, meters, logs and durable synthetic fixtures were collected before
removing the four owned VMs, disks, watchdog and temporary credentials. Absence
was verified across all eight Proxmox hosts. No production node was used.

## Source Mechanism

Raft progress advances when RawNode emits an Append. The dispatcher separately
owns immutable queued and active copies. A non-snapshot send failure currently
reports the peer unreachable, even if the failed message was a heartbeat that
the receiving peer explicitly rejected because its ingress queue was full.

ReportUnreachable moves Replicate to Probe and clears inflights; it does not
remove old Append copies from the dispatcher. A later heartbeat response,
including one with a ReadIndex context, can trigger another Append. Delayed
failure reports can also reset a peer that has already recovered. Repeated
delivery remains real decoding, receipt validation and owner work even if the
follower immediately reports its already-committed index.

This is a source-supported amplification mechanism, not yet a measurement of
its contribution to pair 06. Earlier different-leader diagnostics had unknowns
without drops. Correcting this mechanism alone does not establish the p99 gate
or explain every observed failure.

## First Change

Distinguish only two known overload outcomes for MsgHeartbeat: a local dispatch
lane refusal and an explicit structured remote ingress-full response. Retain
error and drop accounting, but do not translate those outcomes into failure of
the independent Append replication window. Ordinary heartbeat, read retry and
CheckQuorum continue unchanged. No message is treated as delivered or acknowledged.

Remote overload identification must use a narrowly checked structured status,
not error-string parsing or all ResourceExhausted errors. Old peers and ambiguous
network failures retain conservative existing reporting. Actual Append failure,
other message failures and snapshot finish/failure preserve their existing paths.

Keep all queued Append messages in FIFO order. Do not discard by age, index,
apparent range overlap or a newer final applied index. Empty Appends can be the
probe needed to resume replication. No read context is merged or replaced.

Avoid scanning a dedicated context-bearing heartbeat-response lane for a plain
heartbeat response that normal routing never places there. Every queued context
and its original order must remain intact.

## Safety And Regression Evidence

The change concerns negative transport feedback, not positive authority. Keep
each operation's native admission, each message's receipt/session generation,
owner-side Step validation and current result consumption validation. Revocation
between enqueue and Step must still deny the message. Revocation after issue
must not turn an ambiguous submitted write into a definitive mismatch.

The original WAL synchronization, committed application and result publication
order is unchanged. A transport send is not a follower acknowledgment. Use real
RawNodes and genuine responses to reproduce the Replicate-to-Probe reset before
the fix. Keep an old Append outstanding while an explicitly overloaded heartbeat
fails, then test delayed failure after recovery. The candidate must retain the
Append window for known heartbeat overload while actual Append failure still
enters Probe and recovers. Test a healthy quorum and eventual slow-peer catch-up.

Test structured status round trips and negative cases for wrong message type,
reason/domain, unstructured ResourceExhausted, legacy Unknown and connection
failure. Fill the context response lane without losing or merging existing
contexts. Run receipt-revocation, WAL/apply gating and shutdown regressions.
Audit all callers of changed report and transport helpers.

`TestDispatchHeartbeatOverloadPreservesInflightAppend` reproduces the local
heartbeat-refusal reset with three real RawNodes and their actual responses.
Before the fix, the progress changes and the same entry appears twice in the
queued replication messages. With the fix, the original single entry remains
queued, the healthy quorum can commit and complete a read, and the slow peer
catches up. The same test loses a real Append and verifies that ordinary
unreachable reporting still enters Probe and repairs the missing entry.

Separate recovery tests discard an outstanding Append without any failure
report and restore the link with only manual ticks and genuine follower
responses: no new proposal or leadership change is needed. Another test commits
a new write through the healthy voter while the slow heartbeat lane remains
full, then checks eventual catch-up. A real gRPC overload error is also held
until after the peer has acknowledged an old Append and a newer Append is
queued; its late completion must preserve Match, Next, inflights and queued
entry indexes while incrementing error accounting exactly once.

`TestGRPCHeartbeatIngressFeedback` exercises actual gRPC status serialization,
keeps the local queue-full cause available through errors.Is, and distinguishes
typed heartbeat overload from other codes, details, domains, reasons, message
types and legacy errors. No protocol field or peer capability is added.
Mixed-version links preserve conservative reporting unless both endpoints
support the typed status. Downgrading either endpoint can restore the old
amplification, and new receivers change the corresponding per-code metric
bucket from Unknown to ResourceExhausted. This is not an authority downgrade.

The earlier Lean publication and durable-prefix models remain unchanged: this
patch adds no positive issue, ACK, result or authority transition. Those models
do not prove the concrete dispatcher, retry liveness or performance. The real
RawNode and existing admission/durability tests supply separate runtime evidence.

## Further Work And Acceptance

The synchronous dispatcher still lacks the asynchronous pipeline's pre-clone
byte reservations. Count limits alone can retain large queued Append payloads.
Any subsequent byte-bound design must include active sends, independent control
capacity, peer fairness, maximum legal-message progress and every retirement
path. A smaller byte cap alone can increase drops and unreachable reports; it
must not be assumed to solve congestion. This is separate from the first change.

Measure first-growing waits in a separately hashed diagnostic build if needed:
client queue, capability/native admission, dispatch enqueue-to-send, per-peer
Append ranges and progress transitions, WAL and Pebble sync, snapshot export and
pin lifetime. Keep all data synthetic and traces finite. Diagnostics cannot be
used as acceptance results or sent with credentials/raw stack arguments.

After a real fix, require signed push, latest-HEAD normal/security review and CI,
durability and fault-injection tests, then fresh identities for the original
primary and hot campaigns. Keep independent calibration, ten alternating pairs,
deadlines, attempts, workload, control and every numeric gate unchanged. Preserve
every failed prefix; do not rerun unchanged failures to select a favorable result.
