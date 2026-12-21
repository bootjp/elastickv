# Physical Snapshot Object Offload

Status: Partial — M0/M1/M2 implemented; M3 publication and retention runtime, corruption drills, operations runbook and bounded three-node local recovery acceptance for one and two data groups implemented; broader operational acceptance pending
Author: bootjp
Date: 2026-07-19
Updated: 2026-10-22

## 1. Scope

This design owns storage-tier milestone M4 from the scaling roadmap: periodic,
per-Raft-group physical snapshots stored in an external S3-compatible object
store, bounded retention, and restore into a fresh elastickv data directory.

The design depends on the Pebble SST ingest snapshot transfer contract from
PR `#1130`. It does not copy, parse, or reimplement that format. The object layer
treats the complete FSM payload as opaque bytes. On restore, `kvFSM.Restore`
dispatches the inner store payload to the existing receiver, so `EKVSSTI1`
uses the same manifest validation and `pebble.DB.Ingest` path as routine Raft
snapshot transfer. Legacy payloads remain valid through the same receiver.

PR #1130 is still in review. The first implementation slice therefore lands
only the independent substrate:

- open the newest WAL-valid, persisted Raft/FSM snapshot as a single-use
  stream paired with its index, term, ConfState, byte count, and CRC32C;
- pin the opened `.fsm` descriptor while it is streamed so local snapshot
  retention cannot switch the artifact under an upload;
- prepare a fresh Raft data directory from a complete opaque FSM payload
  without adding a second KV snapshot header;
- preserve the existing logical/external restore API and its header behavior.

No object client or runtime scheduling is enabled by this first slice.

The M1 object-store-neutral substrate now adds:

- a `snapshotoffload.ObjectStore` interface with a local filesystem
  implementation for deterministic tests and offline drills;
- an S3-compatible implementation backed by AWS SDK v2, including optional
  path-style endpoints, SDK credential-chain loading, server-side encryption
  headers, immutable `If-None-Match: *` writes, SHA-256 metadata, and optional
  checksum headers;
- the v1 JSON manifest schema and content-addressed payload key layout;
- payload-first publish from `OpenPersistedSnapshotExport`, including exact
  byte count and SHA-256 verification before manifest commit;
- manifest-driven restore that downloads the opaque payload, checks exact
  length and SHA-256, then calls `PreparePhysicalSnapshotRestore` with
  operator-supplied target membership.
- `cmd/elastickv-snapshot-offload publish` and `restore` for local and
  S3-backed operator workflows.

The runtime scheduler is implemented and wired into main.go, opt-in via
`--snapshotOffloadBucket` (or `--snapshotOffloadLocalDir`). Retention/GC and
corruption drills from PR #1222 are integrated. GC requires a separate explicit
rollout gate; publication alone never enables deletion. A bounded three-node,
single-data-group local recovery drill has passed; remote-S3, multi-group and
long-duration operational acceptance remain outside that receipt. The runbook is at
[`../snapshot_offload_operations.md`](../snapshot_offload_operations.md).

## 2. Safety boundary

The exporter consumes only snapshots already committed by the etcd engine:
the WAL-valid `.snap` metadata names an index and term, its `EKVT` token names
the matching `.fsm` file and CRC32C, and the `.fsm` payload is streamed from one
open descriptor. It must not call `StateMachine.Snapshot()` independently from
a timer. Doing so would capture FSM bytes without an atomic Raft
index/term/ConfState witness.

For token-backed snapshots, export performs three integrity checks:

1. token index equals `Snapshot.Metadata.Index`;
2. the footer read from the pinned descriptor equals the token CRC32C before
   bytes are exposed;
3. CRC32C recomputed while streaming equals the token after the final byte.

The object publisher additionally computes SHA-256 and exact byte count during
that same stream. A short read, local mutation, remote write error, or checksum
mismatch publishes no manifest.

## 3. Object layout and commit protocol

The external bucket is a disaster-recovery dependency and must not be the S3
adapter of the cluster being backed up. Storing the cluster's own physical
snapshot inside its FSM creates circular recovery and reintroduces payload
growth into Raft.

```text
<prefix>/v1/payloads/sha256/<first-two>/<sha256>.fsm
<prefix>/v1/groups/<group-id>/snapshots/<index>-<term>.json
```

Payload objects are immutable and content-addressed. The per-group JSON
manifest is the commit marker and contains:

- schema version and creation time;
- source cluster identity and Raft group ID;
- snapshot index, term, and ConfState;
- payload object key, exact length, SHA-256, and source CRC32C;
- binary version and snapshot feature capabilities used by the writer.

Publication order is payload first, manifest last. A retry may overwrite an
identical payload key, but it must reject a different length or checksum. A
manifest is visible only after the payload upload and remote integrity check
succeed. Temporary multipart uploads are aborted on cancellation and swept by
bucket lifecycle policy.

## 4. Scheduling

Each process examines its local Raft groups, but only the current group leader
may publish. The scheduler uploads a persisted snapshot only when its index is
greater than the last successfully published index for that group. Leadership
is checked before opening the snapshot and again before publishing the
manifest; loss of leadership may leave an unreferenced content-addressed
payload but never a committed manifest.

The schedule is opt-in. Initial defaults are one scan every 15 minutes and one
upload at a time per process. Jitter spreads multi-group work. Snapshot
creation cadence remains owned by the Raft engine; object offload never forces
an extra state-machine snapshot in this milestone.

Each publication has a configurable deadline (`--snapshotOffloadPublishTimeout`,
default 10 minutes). Deadline expiry releases the upload slot, records a failed
attempt, and lets the scheduler retry on a later scan.

## 5. Retention and reference lifecycle

Retention is per group and combines a minimum generation count with a time
window. GC runs in two phases:

1. list and validate manifests, retain every manifest inside the policy plus
   the newest successful manifest, then delete expired manifest objects;
2. after a grace period, rebuild the live payload SHA set from all remaining
   manifests and delete only payload objects with no live reference.

Payload reclamation is **two-pass mark-and-sweep with storage-visible
claims**. A pass that finds a payload unreferenced and past its grace
*marks* it; only a later pass that finds the same object unchanged, with
the mark aged past `MinMarkAge`, may claim and delete it.

Claims close the race that an ETag precondition cannot. A publisher
conditionally creates `<prefix>/v1/claims/sha256/<shard>/<key-hash>.lock`
before it creates or reuses a payload and holds that claim until the
manifest commit completes. GC conditionally claims every sweepable
payload **before** its authoritative manifest scan, holds all those
claims through deletion, and skips a payload already claimed by a
publisher. Therefore a publish that wins first is either still holding
the claim or is visible in the final scan; a GC that wins first prevents
the publisher from committing until the sweep finishes. The payload
body is not rewritten merely to advance mtime, so content-addressed
deduplication does not re-transfer multi-terabyte snapshots.

Manifest reuse uses the same claim protocol. Because manifests are
small, a matching reused manifest is refreshed while claimed. GC claims
every initially expired manifest before the authoritative final scan,
holds those claims through deletion, and deletes only manifests whose
size, mtime, and ETag still match the initial scan. A manifest that was
refreshed before GC won its claim, or whose claim is held elsewhere, is
kept; its payload is added back to the live set before payload sweep. The
refresh advances the existing schema-v1 `created_at` value by one nanosecond,
which changes the manifest bytes and ETag even when the caller supplies the
same timestamp. This avoids depending on object-store timestamp precision
without making newly written schema-v1 manifests unreadable by older binaries.

The mark state is in-memory and per-process. Losing it on restart
delays reclamation by one pass and never advances it. Marks for objects
absent from a pass's (complete) listing are pruned, so external
reclamation cannot leak them.

Claim objects are released with a conditional delete even when the
calling context is cancelled. A process crash can leave an orphan claim;
that fails safe by delaying publication and reclamation for the hashed
target key. Publication waits at most 30 seconds with bounded exponential
backoff, then returns a retryable `ErrObjectClaimed` so an orphan cannot
occupy the scheduler's upload slot indefinitely. GC never waits for a busy
claim and retries on a later pass. All claims held by one GC pass share one
30-second cancellation-independent cleanup deadline, so shutdown latency is
bounded independently of the number of claimed objects. Operators may remove
an orphan claim only after confirming no publisher or GC owns it. Automatic
lease expiry is not used because expiring a live claim reopens the data-loss
race.

Malformed manifests fail closed: they are reported and excluded from both
automatic manifest deletion and payload reclamation. Listing failure,
pagination failure, or an incomplete group scan performs no deletes. This
keeps retryable publication or object-store inconsistency from reclaiming a
payload still referenced by a committed manifest.

## 6. Restore

Restore is offline and targets an absent data directory:

1. fetch and validate the selected manifest;
2. download the payload to a same-filesystem temporary regular file while
   enforcing exact length and SHA-256;
3. fsync and atomically rename the verified download;
4. call `PreparePhysicalSnapshotRestore` with manifest index/term and
   operator-supplied target membership;
5. start elastickv normally. `kvFSM.Restore` consumes the complete FSM header,
   and the store receiver performs SST manifest verification and ingest when
   the opaque inner payload is `EKVSSTI1`.

The target membership is explicit operator input rather than copied blindly
from the source ConfState. This supports disaster recovery onto replacement
addresses while keeping source membership in the manifest for audit.

## 7. Configuration and security

The runtime slice will require an external endpoint, bucket, prefix, region,
credentials provider, schedule, retention count/window, upload concurrency,
and server-side encryption mode. Static secrets must use file or environment
providers and must not appear in process arguments or manifests.

**Versioned buckets.** Retention deletes by key, not by version. On a
bucket with S3 versioning enabled a keyed delete only writes a delete
marker, so the bytes persist as a noncurrent version that later
listings cannot see: GC reports successful reclamation while storage
grows without bound. Each GC pass calls `RetentionStore.ValidateRetention`
to check bucket versioning before scanning or deleting anything, and
rejects `Enabled` or `Suspended` by default. Operators that have already
configured noncurrent-version expiration must acknowledge that policy
explicitly with `--s3-allow-versioned-with-lifecycle`; the code cannot
prove the lifecycle configuration itself. Store construction and read-only
restore do not query versioning or require this acknowledgement. Unknown
versioning modes and versioning-query failures abort GC.

**Claims rollout gate.** GC is disabled unless its caller supplies
`GCOptions.VerifyPublishersUseClaims`. Before every pass, this callback must
confirm that all publishers sharing the prefix, including standalone CLI jobs,
use the claims protocol and that legacy in-flight publications have drained.
Upgrade publishers first while GC is disabled, drain/stop all legacy jobs, then
enable the verifier. Before rollback or restarting any legacy publisher, make
the verifier fail, stop and drain any active GC pass, and only then resume the
legacy publisher. Claims cannot protect a publisher that ignores them; a
process-local build version or successful claim acquisition is not evidence
that the rollout is complete. The runtime supplies the verifier only after the
operator sets `--snapshotOffloadGCClaimsRolloutComplete`; `NewGC` refuses a
missing verifier. GC remains disabled unless `--snapshotOffloadGCEnabled` is
also set. Passes run serially with configurable interval, timeout and policy.
Shutdown cancels and drains both workers before closing their shared store.
The rollout assertion covers standalone publishers as well as Raft members;
it is not automatic cluster capability discovery.

Storage-envelope encryption protects values but not all physical keys and
metadata. The external bucket therefore requires private ACLs, TLS, and
server-side encryption (SSE-S3 or SSE-KMS). Anonymous reads and writes are a
deployment failure. Object credentials need only scoped list/get/put/delete
permissions below the configured prefix. GC additionally requires
`s3:GetBucketVersioning`; a restore role needs only object reads (and any
applicable KMS decrypt permission).

## 8. Milestones

| Milestone | Scope | Status |
|---|---|---|
| M0 | Persisted snapshot export handle, complete-payload restore preparation, focused design | Implemented in the first substrate PR |
| M1 | Object client interface, S3-compatible implementation, immutable payload/manifest publication, download verification, operator CLI | Implemented: local and S3 stores, manifest schema, payload-first publish, verified restore, and publish/restore CLI |
| M2 | Leader-only per-group scheduler, metrics, jitter, concurrency bounds, cancellation and restart idempotency | Implemented: `internal/snapshotoffload/scheduler.go`. Leadership is checked before the snapshot is opened and re-checked immediately before the manifest commit via `PublishOptions.VerifyLeader`; uploads are bounded (default one per process) with interval jitter; cancellation is treated as shutdown rather than publish failure; restart idempotency comes from the object store, since publish reuses a matching committed manifest. Runtime wiring and flags shipped in the M3 slice below. |
| M3 | Retention/GC, restore drills, corruption tests, multi-node acceptance, operational documentation | Partially implemented: publication runtime, opt-in gated GC using the §5 implementation from #1222, metrics and operations runbook. Corruption drills cover truncated, over-length, missing and tampered payloads. GC validates versioning and requires explicit claims rollout verification. Bounded three-node/single-data-group acceptance passes periodic publication, surviving-quorum writes, actual GC and isolated replacement recovery with local FSM/adapter values and applied-index checks. A separate bounded three-node/two-data-group drill restores both groups and verifies local and public reads and new replicated writes in each. Remote-S3, distributed transaction consistency at a shared recovery point, and long-duration acceptance remain open. |

The filename and header remain `partial` until M1-M3 complete the central
object-offload subsystem. At that point the completion PR must use `git mv` to
rename this file to `2026_07_19_implemented_physical_snapshot_object_offload.md`,
change the header status, update every reference, and verify with `rg` that the
old path is absent before requesting review.

## 9. Acceptance criteria

- Opaque `EKVSSTI1` bytes round-trip without object-layer parsing or header
  rewriting and restore through the #1130 ingest receiver.
- Snapshot metadata and FSM payload always refer to the same Raft index.
- Corrupt local payload, footer/token mismatch, truncated upload, remote
  checksum mismatch, or malformed manifest cannot publish a committed
  snapshot.
- A publish interrupted before manifest creation is invisible to restore and
  later reclaimed only after the GC grace period.
- Restore never mutates an existing destination and leaves no published target
  directory after checksum or preparation failure.
- Retention never deletes the newest valid manifest for a group and never
  deletes a payload referenced by any retained manifest.
- Restart and leadership change do not duplicate committed indexes or run
  unbounded concurrent uploads.
- A multi-node drill restores each group from external objects into fresh data
  directories and passes adapter reads after normal Raft startup.

The bounded local acceptance drill uses the existing three-node gRPC bootstrap
fixture with one data group and an independent durable filesystem object root.
It must observe scheduler-created generations (not seeded snapshot files), keep
committing writes with one replica stopped, reclaim old generations through the
runtime GC, and restore the retained generation into an isolated replacement
cluster with fresh directories and addresses. Acceptance checks adapter values,
Raft/FSM applied indexes and a new replicated write after restore. The two-data-group variant uses the same fixture with separate routes and
verifies each restored group using the catalog recovered from disk. The
[operations runbook](../snapshot_offload_operations.md#8-bounded-local-recovery-acceptance)
describes both drills and their scope.

## 10. Intentional non-goals

- Parsing or duplicating the SST ingest stream owned by #1130.
- Uploading user S3 object blobs; that is owned by the S3 Raft blob-offload
  design.
- Logical, cross-adapter, vendor-independent backup; that is owned by the
  logical backup design.
- A cluster-wide atomic timestamp across groups. This milestone produces
  independently restorable per-group physical snapshots.
- Continuous WAL archiving, incremental backup, or cross-region authority and
  fencing.
