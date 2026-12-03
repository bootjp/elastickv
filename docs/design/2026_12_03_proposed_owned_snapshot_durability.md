# Owned Local Snapshot Capture

Status: Proposed
Author: bootjp
Date: 2026-12-03

The implementation and proof are on the pending CAS branch, not yet on main.
This status does not authorize performance adoption.

## Decisions

- Keep foreground durability and all external formats unchanged.
- Opt in only on the synchronous file-backed owner with explicit pin ownership.
- Treat failed Close as unconfirmed release and reject source replacement.
- Keep protocol proofs, executable recovery tests and performance gates separate.

## Milestones

- Implement owner capture and retirement, with a source-side lifetime guard.
- Check Lean-to-Go ordering and crash/reopen regressions, including NoSync mode.
- Complete fixed-criteria performance revalidation and retain unsuccessful runs.
- Pass reviews and CI on the final pushed HEAD before integration.

## Scope

The synchronous, file-backed Raft engine may use the optional
`raftengine.OwnerSnapshotCapturer` capability. KV forwards this to the optional
store capability and preserves its backup-pin and encryption-checkpoint gates.
Capture pins one immutable Pebble view and its SST table format at the current
applied boundary. Header, cutover, index and cloned ConfState are captured by
the serialized Raft owner. Metadata and raw rows are read from that same pin
later, on the existing snapshot worker. No capture-time filesystem copy,
checkpoint, forced WAL sync, scratch directory or SST materialization is needed.

This does not enable asynchronous Raft storage or acknowledge writes earlier.
Public Snapshot, backed TSO, bootstrap/configuration snapshots and the async
storage pipeline retain their ordinary capture path. The existing SST/native
wire formats are unchanged. Native fallback is allowed before SST output, not
after a partially emitted bundle.

## Ownership And Failure

The engine retains one pending identity across channel dequeue. Under
`snapshotMu`, either the worker exports, closes and publishes, or received
restore retires and closes the old capture before touching the source DB.
A retired callback skips both export and publication even if restore failed
before MemoryStorage's snapshot index advanced. Shutdown stops admission,
joins the worker and drains buffered or otherwise pending captures.

Close is attempted once for each raw handle. Failure is reported and fences
later capture/restore; it does not prove physical release. The Pebble store
also counts its owned pins under `dbMu` and rejects Restore/Close before any
source replacement if one remains. This guards callers that log an engine
Close error and proceed to store cleanup. Only a successful pin Close releases
that count; a repeated Close cannot release another handle's pin.

The worker retains persistence errors before delivering its result. Shutdown
joins it and reports these errors even when the result was discarded on stop
or left unread in the result channel. A normal-close sentinel cannot hide a
file-sync or SaveSnap failure.

Cross-process artifact ownership uses a stable lock under
`<parent>/.elastickv-store-locks/<store-basename>`, outside the DB directory
that restore renames. It spans open, restore and close. Recovery of a missing
live directory requires that lock; scratch cleanup additionally follows a
successful Pebble open and metadata validation. A duplicate open, including
one blocked by a raw Pebble owner, cannot sweep an active export. Lock inodes
are never unlinked while stores may be open.

The service must be able to create this lock directory in the DB's parent,
or the operator must pre-create a writable lock directory for its service
identity. Merely having write permission inside the DB is no longer sufficient
when the sibling lock directory is absent. A shared parent needs appropriately
scoped lock-directory ownership; do not make it world-writable. This permission
requirement is an accepted operational change, not a replicated data format.

Offline dedicated-TSO preparation permits creation of only its fixed empty,
regular sibling anchor and its container. It still traverses that container:
unknown names, nonempty anchors, symlinks and type substitutions are rejected.
An anchor present in the original backup cannot disappear on resume. Other
source paths remain immutable, including empty directories. Reference stores
used for full-image verification keep their locks inside their private temporary
tree. A physically empty control-store directory is an allowed interrupted
creation prefix; a populated store must pass the existing exact image check.

One in-flight capture bounds handle count, not retained disk bytes. Concurrent
writes and export duration determine how much history a Pebble pin retains.
There is no promise that the first device-sync delay disappears.

## Durability Order

Foreground write success still follows durable Raft WAL, quorum commit and FSM
apply. Default FSM sync and the existing optional WAL-backed NoSync mode retain
their prior semantics. A later successful update may occur while an older
captured image is being exported; its log suffix must remain recoverable.

The local publication sequence is unchanged:

1. Write the captured payload and CRC to a temporary file.
2. Flush buffers, sync and close the file, rename it, then sync its directory.
3. Successfully close the source pin.
4. Force the FSM durable applied-index fence before saving Raft metadata.
5. Persist the Raft snapshot record identifying the complete file.
6. Create the MemoryStorage snapshot and compact its prefix.
7. Release WAL locks for that prefix, then attempt segment/file purging.

The source fence synchronously commits `max(existing, requested)` even when
the visible index is already equal or ahead: that visibility may come from a
NoSync batch. It must not return success without a sync or rewind the index.
Disabled WAL and actual sync failure do not establish this fence. This can
add one real sync per snapshot where the old early-return path skipped it;
foreground writes retain their configured sync mode.

Failure before publication does not authorize log reclamation. A crash before
the new Raft record is durable uses the old complete snapshot and retained WAL.
An ambiguous SaveSnap can leave either the old or new whole record, but each
must identify a complete matching file. The suffix needed after either selected
cut remains durable. A successful operation is represented by the replayed
logical state, not necessarily by an indefinitely retained historical raw row:
later deletes, overwrites and TTL transitions still have their normal meaning.

## Lean And Implementation Mapping

`lean/OwnedSnapshot.lean` proves invariants by induction over arbitrary finite
modeled interleavings, not by assuming the desired invariant at each step.

| Model / theorem | Go boundary |
| --- | --- |
| `capture_is_one_cut`, `durable_export_is_original_capture` | `captureLocalSnapshotRequest`, KV `captureSnapshot`, Pebble `CaptureOwnerSnapshot` and owned `WriteTo` |
| `late_dequeue_skips`, `failed_restore_invalidates` | pending pointer identity under `snapshotMu`, retirement before `applyReadySnapshotLocked` invokes FSM restore |
| `no_second_close_attempt`, `shutdown_closes_each_pending_pin` | `closeLocalSnapshotLocked`, worker join and `drainLocalSnapshots`; store pin guard prevents premature source close |
| Write stages through directory sync | `writeFSMSnapshotPayload` and `writeFSMSnapshotFile` |
| bump, save, create, compact, release | `persistLocalSnapshotPayloadLocked`, `persistCapturedLocalSnapshot`, `publishLocalSnapshot`, disk-phase purge |
| `publication_requires_durable_pair`, `reclaim_requires_publication` | complete-file token and persisted record precede memory publication/log release |
| `local_crash_covers_all_acks` | synced WAL extent, ordered apply/ACK history, same-cut image and retained suffix for every successful update |

The durability theorem assumes a valid initial replay prefix and deterministic
foreground application at each Raft index. For every local trace and crash
choice it proves a matching complete recovery file and, for each ACK, either
inclusion in that snapshot prefix or retention of the entire durable log suffix
needed to replay through the ACK's index. Received restore/rebase durability is
a separate protocol; the local theorem excludes DB-swap events rather than
silently assuming an arbitrary received image preserves local history.

The model's cut index is the outer Raft capture boundary. It is not an assertion
that Pebble's stored data-applied metadata equals that boundary: non-data Raft
entries may advance the former boundary without a new data batch. The captured
metadata's presence/absence is preserved byte-for-byte in the existing format.

Assumptions remain explicit: immutable Pebble pins, correct atomic FSM batches,
deterministic replay, truthful sync, atomic rename, whole-record Raft recovery,
mutex/join ordering, and correct WAL retention above its release floor. CRC32C
is not treated as a cryptographic proof. This is a logical protocol proof, not
machine extraction or verification of all Go, Pebble, OS, device failures,
distributed transaction semantics, liveness or latency.

Negative controls exhibit premature WAL release losing ACK coverage, index-only
validation accepting a retired DB generation, shutdown without drain leaking a
pin, and mixing older metadata with later live rows. Lean 4.24.0 checks without
`sorry`, `admit`, custom axioms or native evaluation. The main invariants and
durability theorem use only Lean's reported `propext` and `Quot.sound`.

## Validation And Adoption

Regression tests exercise real Pebble views, restore failure before/after DB
replacement, both lock winners, shutdown drainage, close errors, encrypted V3
retirement/adoption rows and metadata fidelity. Subprocess crash recovery uses
the real file writer and Raft WAL in sync and NoSync modes, reconstructing into
a fresh store so surviving source Pebble files cannot mask a missing WAL suffix.
The same cases also reopen the original store through the native skip path.
Crashable VFS tests discard unsynced bytes before reopening and verify that the
source fence preserves both the monotone index and its row. These are storage-
model tests, not physical power-cut experiments. Not every syscall crash prefix
or failed directory/file close is injected.

Performance adoption remains separate. Prior failed campaigns are retained in
the host-benchmark evidence; neither this proof nor short diagnostics turn them
into passes. Revalidation uses fresh test identities on disposable hosts, the
same workloads, calibration, deadlines, retry policy and paired thresholds.
