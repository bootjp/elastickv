# Activate DynamoDB item receipts per Raft group

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Problem

For #1657, unrelated DynamoDB item writes can both pass application OCC
and then collide on the V4 attempt receipt. V4 reduces the physical
primary to the table route. Changing this function would give two
replicas different writes for an identical WAL entry during an upgrade.
The table receipt also has to remain available to a retry that began
before activation.

## Replicated cut and compatibility

Keep V1–V4 semantics byte for byte. V4 always uses the routed table key,
including during replay or a retry that spans activation. Introduce two
versioned plaintext frames inside the existing proposal envelope. The
prefix starts with reserved opcode 0x06 which old FSMs halt on.

- Activation `\x06DDA\x01` carries the group ID and a digest of the
  stable native configuration (including configuration index and member
  IDs, excluding per-node rendered addresses). Commit the entire marker at
  `ReplicatedControlPrefix + "dynamodb-item-receipt-v1"` together with
  the applied Raft index. The control record follows the existing MVCC
  snapshot path. A new leader on the same configuration can use this
  marker while a peer is offline.
- Data `\x06DDI\x01` carries exactly one deterministic protobuf Request
  with V5 metadata (V4 layout, distinct version, 16-byte ID). Require
  one-phase, no CAS, a real item primary and a matching first user write.
  The only additional item mutation allowed is deletion of one migration
  source in a strictly earlier generation of the same table.
  The adapter derives both locations from the same logical key using
  their respective schemas before constructing the physical mutations.
  Reject duplicate writes, malformed data, other phases, nested or
  unframed V5 (including batches), and unrecognized versions. No
  conversion to V4, legacy, generation frames or 2PC after selection.
  Before selecting a format for a new item plan, keep promoted routes
  with an active route policy on their generation-scoped OCC path.
  The generation frame cannot carry V5 metadata. An ordinary route in
  the same certified group remains eligible for V5.
  Admit only on a certified configuration. Apply requires the prior
  durable group activation, never current membership or an environment
  variable. The frame and metadata select the receipt rule even when a
  later activation has recertified membership. Keep bootstrap validation,
  encryption and log scanning consistent with native decoding.

Only a required-mode leader activates. Its maintenance worker checks
the existing V4 marker, then checks every voter and learner, including
itself, for a required-mode capability scoped to the exact group and
member ID via the existing distribution peer probe. A missing address,
wrong ID, unsupported member, incomplete configuration, joint transition
or timeout defers activation. No peer probes run in the write path.
Propose with the captured term, configuration index, private activation
proof and ordinary encryption envelope. Before append the actual Raft
owner validates the context and recomputes the native marker. Item
data, including forwarded data, requires a current V4 and item marker.
Pending membership changes and snapshots block certification and item
admission. A configuration change invalidates certification until a new
activation commits. Normal V4 entries remain legal at any point where
their own gate allows them. An uncertified item attempt fails closed.

## Durable downgrade fence and enrollment

First roll the new binary with the option off. Old and new binaries
interoperate using the normal transport and V4 while the rollout is
in progress. Only after all members are upgraded, drain clients and
restart the data group with `ELASTICKV_DYNAMODB_ITEM_RECEIPTS=1`.
On a process hosting multiple data groups, set
`ELASTICKV_DYNAMODB_ITEM_RECEIPT_GROUPS` to the comma-separated IDs being
switched. Without a list the option selects every data group hosted by
that process. Select a group only after coordinating all its members.
Allow a maintenance window for this separate, irreversible protocol
switch. A partial switch partitions old and required traffic. Neither
side can progress without a majority. Finish the transition on the
remaining nodes and wait for the item receipt activation to commit
before resuming clients. A required-mode follower must observe the
owner's read index before selecting a format for a new item attempt.
The dedicated timestamp group and groups which never opt in retain
their existing transport.

Under exclusive recovery ownership, validate the directory and
atomically extend the raft-engine marker with a required suffix before
exposing transport. Retain the original etcd / etcd+m1b or protected
bootstrap V1 / V2 identity and MVCC requirement. Sync file and parent
directory. Reject a missing marker on established state, an invalid
pair, a failed sync or an unknown format. Only the normal fresh
bootstrap may create a base marker. Intent publication and repair
preserve the strongest fence. Old binaries reject extended markers.
Activation requires the durable marker on every member. It also
remains mandatory on restart after clearing the option. Never publish
a snapshot of activated state over a legacy connection.

Only peers with that required marker send and accept the exact
invalid-for-legacy prefix (`\x00EKVR\x01` plus group ID) around each
serialized Raft message and snapshot header. There is no fallback.
Legacy and unprepared binaries cannot decode these messages. Required
nodes reject unframed traffic even before activation. This includes
unary, election replies, stream messages, both snapshot RPCs, streamed
FSM files and removal delivery. Reject incompatible headers before
staging a snapshot or handing a message to Raft. Protected peer
decoders must check group binding and still validate canonical inner
protobuf, identity, role and route. This is version negotiation in the
existing crash-fault model, not authentication. The existing peer
authentication policy still applies. An old executable using an earlier
disk image cannot exchange votes, logs or snapshots with required nodes.

Check required capability on ordinary additions, address changes and
promotion. Protected bootstrap reserves a learner before it can be
probed. A pending configuration blocks activation and a committed
configuration change invalidates the old proof. An unprepared learner
cannot catch up, even through the prejoin snapshot lane. Provision in
required mode and allow existing protected admission to complete before
recertification. If interrupted, provision the same candidate in
required mode and resume the same operation. Keep protected promotion
and removal disabled. Never bypass V4, snapshot or bootstrap checks.

## Identity and retries

Only a new, enabled one-phase DynamoDB single-item plan with a certified
item group selects V5. At ingress, choose the format and generate the
attempt ID before checking whether this process can issue a timestamp.
The default group's leadership affects timestamp allocation only. The
item group's applied configuration determines its receipt format.
Carry the format in the operation and metadata. Set the primary to the first written item (put target or
deleted source), including the table generation and full encoded key,
even when an index or old location sorts first. V4 retains the original
minimum-key primary. Use a separate reserved
`!txn|meta|ddb-item|<full primary><SHA256(full primary)>` receipt whose value binds
the attempt ID and the digest. Commit this non-expiring record with
user mutations and OCC checks. A retry probes its original namespace.
Other adapters and multi-item transactions retain their existing rule.

Retain the exact primary, format, attempt ID, read voucher, observed
route, immutable write set and all possibly committed timestamps across
redispatches. A first commit C1 can lose its reply. A V4 no-op at C2
after activation can also report a conflict without recording a version
at C2. Never infer from that absence that C1 failed. On ambiguity,
probe exact receipts at all candidates through the current fenced owner
and check the latest receipt in that namespace. An exact match can
prove a superseded receipt. Acknowledgement still runs the generation
check and cleanup. Matching user bytes or a tombstone cannot prove an
attempt. A changed route, lost proof, unsupported fallback, mismatched
identity or failed fence yields outcome unknown. Do not mint a new ID
or recompute after an unproven outcome. A follower or a node that does
not lead the item group forwards the first plan without a timestamp
and requests one from its owner. The same rule applies when the item
leader delegates timestamp issuance to the local verified proposal path.
A V4-capable group retains its attempt ID during a rolling upgrade. An
activated group hands off an unstamped first V5 operation. Only the
owner's stamping path accepts this form. Both the durable decoder and the
Raft frame require a commit timestamp. A retry must already be stamped.

If the forwarded response is lost, the sender has no candidate timestamp.
It can acknowledge only a matching receipt newer than the read, on the
same tracked route after a read fence. A missing or superseded receipt
cannot prove rejection. Do not retry or replan an ambiguous forward.

An indexed apply rejection due to a lock on the first dispatch
allows a new read and attempt. A lock error alone cannot establish
rejection. A certified pre-apply rejection of a first dispatch can replan. A
rejection of a retry cannot cancel an earlier ambiguous result. Only
replan after a real OCC conflict if stable owner reads also prove
absence (no receipt since the read, no candidate user version and
an intervening write that prevents the original write from landing).
After exact misses, check that the read snapshot is still retained.
An older, downgraded attempt may have committed without a receipt.
Compaction can erase that exact version and must invalidate the proof.
Otherwise retain the attempt or return outcome unknown. If membership
temporarily disallows V5, keep its namespace for proof and fail closed
instead of resubmitting the attempt as V4.

## Verification

Reproduce the same-table collision at one read timestamp, then repeat
after the cut with distinct items and with a conflicting same-item
write. Test GSI ordering, recreation, double lost replies across the
cut, superseded receipts, uncertain and certified conflicts, stale
routes, missing capabilities, term and configuration races. Check both
frames and the codec with malformed inputs and round trips. Exercise
snapshot transfer and restore, WAL replay, process restart, leadership
transfer and learner joins. Run a mixed-version rolling transition,
try both downgrade paths, and run Go tests, race checks, lint and
Jepsen. Deployment-default Jepsen alone cannot exercise opt-in mode.

## Cost and rollback

Baseline adoption recognizes both committed receipt namespaces. Live
migration scans exclude both. A protected export verifies the V5 digest
against the primary embedded in its receipt key before routing it by that
primary. Older digest-only receipts still require a separate primary mapping.

The latest receipt occupies space per written item, including after
deletion. Reclamation and migration of historical V4 records are outside
this change. The feature adds background probes, a control entry per
certification and a fixed transport header per required-mode message.
To stop issuing new attempts use the existing DynamoDB one-phase switch.
Keep binaries that understand the committed frames and directory fence.

## Operational checks

An ordinary fresh learner waits for AddLearner before opening the public
services. Until then it answers only the static transaction capability
part of the existing distribution probe. This answer is bound to its
Raft listener and does not claim migration readiness. Protected startup
keeps its existing admission path.

An unprotected restore can use the selected snapshot index as a
conservative configuration index. A changed index invalidates both
certificates even when the addresses are unchanged. A leader must recertify
before admitting the next item frame. A follower may have restored a
newer snapshot while the leader retained the original index. When the
durable V4 and V5 markers still agree on the original configuration,
that follower may forward a fresh unstamped V5 request. Only the owner
checks the markers against its current configuration before append.
An unmatched pair cannot authorize this handoff. Keep all members reachable during recovery.
Do not resume traffic while `transaction receipt activation deferred`
continues to appear in the logs. A retry keeps its original format.
The same check after WAL replay refuses to start a restored replica
whose directory lacks the required marker for its durable activation.

For the process-level test, build the parent server from a clean V4
checkout and use an absolute path to that executable in the candidate
checkout.

```sh
ELASTICKV_RECEIPT_BASELINE=/absolute/path/to/v4-server \
  go test ./internal/server -count=1 -timeout=3m -run '^TestDynamoReceiptRollingUpgrade$'
```

The test uses disposable directories and loopback endpoints. It rolls
one member at a time, transfers leadership to an upgraded member,
drains clients, switches all three members and transfers leadership
again. It compares actual stored receipt records on every replica and
requires the old binary to reject the upgraded directory. To opt out of
one-phase deduplication explicitly, set
`ELASTICKV_DYNAMODB_ONEPHASE_DEDUP=0`. This does not undo a protocol
switch or allow an older executable to rejoin.
