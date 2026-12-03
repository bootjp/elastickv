# Owned Snapshot Scratch Durability

Status: proposed, performance adoption pending. Extends the owned local snapshot
design; it does not change the CAS workload or admission contract.

## Evidence And Non-Claims

R8 on c5a7a23880 failed both original performance gates. Primary independently
calibrated 248/s and froze 198/s. Pair03 Fresh recorded 4,018 UNKNOWN responses
and 4,024 deadline misses in 23,760 scheduled operations. The 15 complete windows
before that failure verify 213,839 ACK links; there is no complete-primary or
final-head claim. Hot calibrated 62/s and froze 49/s. Its 40 windows contain
zero UNKNOWN, miss or unsent operations, and 145,799 ACK links and the exact
final head/value verify. Nevertheless the ninth-order paired p99 upper bound
was 1.102134, above 1.05; goodput lower bound was 1.0. Correctness, reviews and
CI passing do not override either performance failure.

R9 restarted the retained R8 data/WAL/identity with a separately hashed timing
overlay. It elected n2 rather than original n1 and is diagnostic, not an
adoption comparison. Two pairs at primary 198/s and hot 49/s had zero UNKNOWN.
The predeclared hot-overload 192/s cell stopped during its first warmup with
nine UNKNOWN responses. All nine sent their last attempt after consuming most
of the one-second deadline in the eight-worker queue. For example, one sent at
8958ms relative to the window with a scheduled deadline of 9026ms, then consumed
further attempts before its final write expired. No snapshot export overlapped
these UNKNOWN responses. This isolates queue/deadline exhaustion in this
over-capacity reproduction, not the cause of every R8 UNKNOWN.

Separately, two leader snapshot workers lasted 4.483s and 3.854s, with owned
export spans of 2.786s and 2.939s. One sampled CPU interval attributed 1.27s to
the prewrite retained-WAL scan. Exported SSTs also use Pebble's file writable,
which flushes, synchronizes and closes every scratch file before hashing and
copying it into the final snapshot stream. Neither observation establishes how
much UNKNOWN or p99 latency a scratch-sync optimization will remove. The full
WAL scan and retained-snapshot validation remain unchanged in this proposal.

## Scope

The synchronous, file-backed Raft owner can capture an immutable store view
between entries and serialize it on its snapshot worker. Only this owned
export selects a transient scratch-file writable. Its terminal operation still
flushes and closes; it does not synchronize the scratch SST. The files remain
exclusive, locally readable work products until copied into the outer image.
No scratch path is ingested, renamed into a recovery root, transmitted as a
path, or selected by restart. Only bytes and a manifest are serialized.

The constructor is passed privately through the shared SST builder and
exporter. Ordinary checkpoint export explicitly retains Pebble's syncing
writable. The constructor is not selected by filename, a global filesystem
override or a process flag. The SST layout, manifest/digests, compression,
rotation, native fallback and pin lifetime are unchanged.

| Caller | Selection |
| --- | --- |
| Owned local file-backed synchronous-Raft SST export | Transient scratch writable |
| Ordinary `Snapshot` and checkpoint SST export | Original syncing writable |
| Asynchronous storage pipeline | Ordinary capture; no transient selection |
| Backed TSO | Existing control snapshot |
| In-memory or missing owner capability | Existing ordinary capture/fallback |
| Owned capture with SST disabled | Existing native stream |
| Snapshot receiver and `db.Ingest` | Receiver-owned files, existing syncs |

Every changed builder/exporter caller must supply its intended constructor.
The engine and KV capture dispatch are independently tested; a future owner
capability caller requires the same durability audit.

## Error And Authority Boundaries

The private wrapper reuses the pinned Pebble buffering and terminal semantics.
It converts a short nil-error underlying write to `io.ErrShortWrite`, including
direct writes larger than the buffer. Finish attempts close even on flush
failure, preserves the first write/flush error, and returns a close-only error.
Abort closes without flushing. The exporter relinquishes its SST writer before
terminal close so a failed Finish followed by Abort cannot close it twice.

A builder failure can use the existing native stream from the same immutable
pin, before the store payload begins. Once SST serialization starts, copy,
destination, size and input-close failures propagate with their byte count;
appending a fallback would corrupt the stream. Best-effort scratch-directory
removal is not the pin release. Failed pin close continues to fence restore,
store close and publication as before.

Scratch completion is not an authority or durability receipt. There is no
positive authority cache, admission reuse, UNKNOWN-to-mismatch conversion or
change to native generation, session, per-operation capability, term/config
invalidation or receipt checks. WAL synchronization, FSM apply and successful
ACK retain their ordering. In particular this optimization cannot make an
operation with an expired scheduled deadline definitively fail after submission.

## Durability And Proof Correspondence

The authoritative outer sequence remains payload/footer flush, file sync,
close, rename, directory sync, successful pin close, durable source-index fence,
`SaveSnap`, memory publication/compaction, then WAL release and success purge.
Source fencing still synchronizes equal/ahead metadata that NoSync apply may
have made visible. Prewrite pruning and its WAL/CRC validation are untouched.

Before outer directory sync, recovery relies on the previous WAL-selected
snapshot and the entire retained committed suffix. Scratch files and the outer
temporary file may disappear. After directory sync but before SaveSnap, an
orphan complete image does not select itself. During an ambiguous SaveSnap,
recovery may select the old whole record or the new whole record; the latter
already references a complete image. WAL release cannot precede publication.
ACKs issued while an older pin exports are covered by the full durable suffix
above the recovered cut, not merely by the ACK's own entry.

Scratch create/write/flush/close/hash/copy/remove project to stuttering in the
existing durable-disk model. Successful serialization additionally requires
exclusive coherent reads of the complete same-pin bytes. Physical scratch
durability is not a premise; successful outer syncs, atomic rename, immutable
pins, whole WAL records, retained contiguous suffix and deterministic replay
remain explicit assumptions. A scratch refinement must lift to
`local_crash_covers_all_acks`, not replace the theorem with a weaker statement.
Lean proves this abstract protocol, not Go buffering, filesystem behavior or
the implementation of session revocation. Deterministic Go fault tests,
crashable VFS and subprocess recovery remain separate evidence; process exit
alone does not evict the host page cache or prove power-loss durability.

## Validation And Adoption

Require real owned multi-SST export/restore with zero physical scratch syncs
and ordinary positive-sync controls; SST-disabled, async, TSO and missing-owner
dispatch controls; short/zero-progress writes, buffered/direct errors, close
precedence, abort and real SST Finish failure; same-cut fallback and partial
output error tests. Keep the existing outer sync, pin-close, source fence,
SaveSnap/release, restore exclusion, shutdown drain, crash recovery and
native/session/receipt revocation regressions. An unsynced scratch-loss test
does not establish outer-directory persistence.

Run focused race regressions, full Go tests/lint, pinned Lean, fresh Jepsen and
latest-pushed-HEAD normal/security review plus all actual CI. Then use fresh
VM disks and identities on the same physical placement and limits, without
timing overlays or profiles. Independently calibrate both original workloads,
freeze 80% of their own passing capacity, retain ten alternating 30s/120s pairs,
eight workers, 1KiB values, four attempts and the one-second scheduled deadline.
Keep zero UNKNOWN, <=1% miss/unsent, >=1000 successes, ninth-order p99 upper
<=0.90 primary / <=1.05 hot and second-order goodput lower >=0.95. Preserve every
failed prefix. No unchanged favorable rerun or diagnostic prefix is a pass.
