# Received Snapshot Pin Ownership

Status: Proposed
Author: bootjp
Date: 2026-12-04

## Evidence and scope

In all twelve normal/race executions of the real three-voter current and
independently revoked receipt controls, the receiver held one pin at the held
final chunk. Ordinary replication passed the checkpoint before Step, and the
native pre-Step barrier then observed zero pins. The finalized file still
existed. These REDs establish premature release. They provide no evidence of
data corruption or explanation for earlier hot UNKNOWN outcomes.

This proposal covers file-backed `SendSnapshot` on the synchronous engine
with protected peer-session ingress. Select this path at receive entry from
engine/transport wiring, independent of whether Raft will accept, ignore or
deny the eventual Step. Plaintext receives retain their existing protection
and server lifetime. The new pin and engine-close join guarantee apply only
to protected synchronous receives. The asynchronous pipeline retains its
file manager, lease retirement and actor joins. Preserve the identity of the
existing count map shared with that manager.

## Receive and handoff

Use a process-local lease per successful receive. Under `snapshotMu`, keep the
lease by index alongside the existing count. An index identifies the shared
canonical path. The lease identifies the particular owner, including across a
same-index retry. Copies of a queue request carry the same lease pointer. This
replaces a separate active-index set and a map of stepped token counts.

1. Register the protected handler before its first `Recv` as described below.
   At the first metadata chunk, require `MsgSnap` with snapshot metadata before
   preparation or protection. Only a nonzero metadata index on the file path
   qualifies for a lease. Preserve the existing inline fallback. Use the same
   predicate at finalization and handoff, including metadata and final payload
   in a single chunk. Reject malformed kinds before they can own a file.
2. Keep the existing stale, storage and duplicate-index checks. Install the
   lease and increment the count together on success. Retain the no-clobber
   hard link in `FinalizeAsFSMFile`. Record whether this receive actually
   linked the canonical file, including a later directory-sync failure.
   A link collision grants no right to remove the existing destination.
   Finalization binds the lease to the locally generated token bytes (including
   CRC32C). Require its decoded index to equal both the lease and metadata index.
3. Pass the lease explicitly with the finalized message through receipt capture
   and enqueue. Until a successful queue send, the RPC owns cleanup. The send
   itself transfers ownership to the queue, even if the owner dequeues it before
   the RPC returns. A failed receipt check or enqueue leaves cleanup to the RPC.
   Failure of `SendAndClose` after enqueue leaves cleanup to the engine.
   Unary, inline and ordinary streamed messages carry no lease. Never construct
   one by decoding caller-supplied data or looking up a message's index.

## Publication and retirement

- In `releaseProtectedReceivedFSMSnapshotsUpToLocked`, skip each index with a
  live lease and release ordinary protections through the requested floor.
  Immediate applied release, local publication and the deferred maximum floor
  all consult the live map at execution under `snapshotMu`. Keep the existing
  TryLock path. No timer, new worker or blocking acquisition on ordinary turns.
- Keep the count visible to `localSnapshotExportReadyLocked` through terminal
  cleanup. All prewrite and postpublication snapshot purges must use the current
  protected indices, including both paths through `snapshotDiskPhase.purge`.
  Pass `protectedReceivedFSMSnapshotIndexesLocked()` to the protected purge
  while the caller still holds `snapshotMu` through deletion. Preserve WAL
  retention. No new disk I/O inside the native arbiter or peer-owner admission.
- For cancellation, truncation, finalization failure, enqueue denial, abandoned
  queued work, denied Step, peer-not-found, committed-ignore and no-Ready ignore,
  finish cleanup outside admission. Close any private spool. In **one**
  `snapshotMu` critical section, verify the lease identity, perform the
  collision-aware file check/removal if this lease published the path, then
  remove the lease and decrement its count exactly once. Preserve a canonical
  file referenced by storage or durable snapshot state, or whose ownership is
  uncertain. Keep the primary error if cleanup also fails. Replace the
  committed-ignore branch's early unprotect with a pure decision. Neither
  the applied-index shortcut nor generic token/index cleanup may release a
  live lease or unlink its path, including for a lease-free unary token.
- For a lease-bearing Step with Ready pending, carry its lease and exact stepped
  token into the next synchronous Ready drain. Enter the snapshot Step with
  earlier Ready work drained and resolve its Ready before stepping another
  snapshot, including a unary one. One owner-local pending slot
  therefore suffices. Resolve only that Step's disposition. A nonempty Ready
  snapshot matches when its metadata index and complete file token equal the
  stepped values and the slot still owns that lease. An inline Ready at the
  same index, or a unary Step with identical token bytes, cannot claim a
  queued or receiving lease. If the Ready omits the stepped snapshot, use the
  ignored cleanup after successful Ready persistence, with the durable collision
  check. An unrelated Ready with no stepped lease has nothing to retire.
- For a matching Ready, retire the lease under `snapshotMu` and retain its file.
  In `persistReadyWithSnapshotLocked` the in-memory success exit follows
  successful `applyReadyLocked`, including FSM restore and storage apply. With
  persistence configured, also require successful `persistReadyToWAL` and
  `persistReceivedSnapshotAppliedIndex`, in that order. Keep the normal bulk
  floor for eligible counts. A fatal Step or Ready error follows existing
  failure handling with its original cause. Carry the in-flight lease into
  shutdown, keep potentially durable files for reopen, and retire only its
  in-memory ownership after writers and handlers quiesce. Never run abandoned
  queue deletion on a lease whose restore or persistence may have started.

## Shutdown barrier

Register each covered RPC with a done signal and the physical abort capability
from `CaptureServerTransportAbort(stream.Context())`. Capture outside locks,
then insert under `t.mu` only while open. Fail before file ownership if capture
fails or registration is closed. Unregister and signal completion together
under that mutex after all RPC cleanup and possible queue sends. Registration
spans the reply. The abort targets the captured connection, including its
multiplexed RPCs.

On normal or fatal shutdown, stop Step consumption and preserve
`publishShutdown` admission invalidation (`AdmissionChanged` /
`SuspendGroup`). A lease-bearing blocking enqueue must select on `closeCh`,
which shutdown signals before joining, even if its queue is full and its RPC
context is still live. Close the registration gate and
copy registered abort/done handles under `t.mu`. Release it, abort the
connections, then join every handler. Concurrent Close callers share the
completion barrier. No abort or join runs under transport, snapshot, native
or peer-owner locks. Admission revocation alone cannot establish completion.

A send racing close can still win its channel select. The joined handlers
were the only producers of lease-bearing requests, and registration is now
closed. Only then, with the synchronous consumer stopped and snapshot workers
joined, dispose individually of abandoned leased requests in the priority and
ordinary queues and `pendingProtectedStep`. Account for a request already
selected by a failing Step and the stepped Ready slot before clearing either.
Use the terminal action for its actual phase. Lease-free inputs cannot create
new owned work during this drain. Complete cleanup before closing persistence,
signaling engine completion or allowing directory reuse.

## Integration review constraints

The integration review adds the following concrete obligations to the preceding
ownership rules. Its first implementation is not accepted merely because the
original pin regression passes.

- Both leased and generic token cleanup must preserve every retained durable
  snapshot reference, not just the current MemoryStorage snapshot. A missing
  snapshot directory is unknown evidence on a disk-backed receiver, not a
  readable empty directory. Reject a token/metadata index mismatch before FSM
  mutation, including the lease-free unary and recovery boundaries.
- Serialize the proven-unreferenced same-index orphan check with acquisition.
  Installing the receive pin must not hide a stale orphan from its own prewrite
  check and make every retry fail with EEXIST. A destination appearing after
  preparation still belongs to the no-clobber link/collision rules.
- Signal existing dispatch and snapshot/catch-up cancellation before joining a
  receiver that can be waiting behind the writer's snapshot mutex. Keep actual
  worker and producer joins before abandoned-lease disposal or storage close.
  Cancellation does not replace final durability checks or discard accepted
  data.
- Preserve plaintext transport reuse semantics. A concurrent plaintext Close
  that waits for earlier teardown must still observe and close a replacement
  cache generation already present at its own close boundary. Protected Close
  remains irreversible and concurrent callers share its completion.
- Failure/reopen evidence must reopen the same real Pebble FSM as well as its
  WAL. Use distinct old and received values and assert the durable applied
  marker together with native commit and recovered data. A fresh empty test
  FSM or a setter that only records a visit cannot discharge this obligation.
  Any unreconciled state must stay closed, never serve an invented prefix.

## Verification and adoption

- Preserve every assertion from the twelve failing real three-node normal/race
  subtest executions.
  Require one pin at the held final chunk and queued pre-Step after catch-up,
  exact retirement and file cleanup, the native response for the current
  receipt and denial for the independently revoked receipt. Preserve the
  newer value, Match and commit assertions and joined goroutines.
- Exercise mixed active and ordinary counts at immediate and contended deferred
  floors. Attempt same-index local publication with a distinct CRC, then force
  higher-index publication with the queued file eligible for purge. Check file
  bytes, protected pair retention, ordinary pruning and resumed publication
  after retirement. Interleave committed-ignore cleanup with a same-index
  writer and verify the writer's bytes survive. Preserve the pre-existing
  destination on a link collision.
- Cover malformed message kind, cancellation, truncation, enqueue denial and
  reply failure after handoff. Close during a held real Recv and after enqueue
  before Step. Require handler exit, no late lease-bearing send, exact queue
  retirement and safe directory reuse without a fixture-supplied join.
- Exercise accepted stepped-token restore on both persistence success exits,
  inline Ready at the same index as a live receive, and lease-free unary token
  cleanup at that index. Inject restore, WAL and durable-applied failures.
  Reopen disk-backed success and failure cases and verify the recoverable
  snapshot/WAL pair, original error and preservation of referenced files.
  Keep existing asynchronous accepted-restore and lease-release controls.
- Require design review and a separate accepted design commit before ownership
  implementation. Retain the all-caller audit, normal/race regressions, five
  independent review lenses, final-HEAD review, CI and CAS/ZSet stress. All
  original primary/hot full adoption gates stand. Earlier incomplete runs
  remain failed. Preserve wire and disk formats, authority and receipt checks,
  native ACK/Match/commit semantics, UNKNOWN classification, deadlines, retry
  and byte-window behavior.
