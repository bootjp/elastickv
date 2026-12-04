# Legacy Redis fence garbage collection

## Scope

Redis hash, list, set, and sorted-set mutations use internal fences for optimistic conflict detection. Older writers stored empty fence values. The [existing internal-record GC](2026_12_02_partial_internal_record_gc.md) reclaims explicitly marked fences. The maintenance CLI extends the same retirement mechanism to a reviewed list of legacy fences in a deployment with a single Raft data group that owns the entire keyspace.

The admin gRPC service requires a bearer token, explicit server opt-in, and a supported single-group runtime. The public `RawDelete` path retains its internal-key guard. The maintenance service accepts only the four Redis collection fence families. Logical Redis data and unrelated internal records are outside its deletion scope. Each candidate uses the same storage protection rules regardless of its logical key name.

## Capture evidence and planning

The candidate file is a gzip stream of hex-encoded internal keys, one per line. The CLI validates the decompressed SHA-256, including line endings, and row count against the capture manifest. The import cursor counts processed rows. Its outcome counts must sum to the cursor, and the cursor must fit within the verified stream. An old checkpoint has no candidate digest, so the operator must verify that both files came from the same job. The generated plan records both the candidate digest and the digest of the exact checkpoint bytes. Both inputs are opened read-only.

The scan that produced the candidate list can contain key names alone. A point lookup in the capture-time `fsm.db` supplies the exact captured MVCC version. The database must come from the named immutable capture and contain a persisted Raft applied index and commit HLC. A timestamp constructed from the filesystem clock or read from an older Raft snapshot cannot certify the capture. An operator-reviewed writer attestation binds the historical use of the empty-value namespace to this capture and candidate digest. Missing capture or writer evidence leaves candidates ineligible for the plan.

The default dry run issues bounded batches of point queries to the settled leader. Each query inspects the fence and the physical records associated with its logical Redis key in one Pebble snapshot. A live direct record, collection metadata, member, index, delta, or TTL record is sufficient to protect the key. This includes expired or empty collections whose records are still live in storage. The output counts eligible, protected, updated, absent, and unknown records. An eligible record has an exact version match with the capture, a recognized empty value with no expiry, a version covered by the retained-through boundary, and no protected logical-key records. The plan records eligible candidates with their input row and observed commit HLC. The CLI does not enumerate the production Redis keyspace.

## Raft admission and retirement

Each apply request carries at most 16 candidates, the capture boundary, the reviewed plan identity, and a contiguous plan cursor range. The leader confirms its term and configuration after a linearizable read, then checks stable whole-keyspace ownership, transaction drain, local and replicated backup pins, storage backpressure, and the committed retention watermark. The existing capability check verifies the configuration and every replica before proposing the legacy GC entry. The leader then records which candidates pass protection checks in a snapshot at a settled apply index. Candidates whose protection scan exhausts its budget stay in storage.

The replicated apply path checks the configuration index, capture index, backup write floor, ownership, replicated backup pins, and transaction drain. It accepts the leader’s logical-key protection evidence only at the entry immediately after the observed apply index and verifies the latest fence version again. If an entry intervenes, the batch leaves the receipt cursor unchanged and can be inspected again. This keeps per-candidate collection history scans out of Raft apply and gives replicas the same decision with different amounts of obsolete MVCC history. See the [bounded apply design](2026_12_04_implemented_bounded_legacy_redis_fence_gc_apply.md).

A successful retirement writes the existing GC tombstone at the observed version and advances the persisted conflict read floor in the same storage batch. A transaction whose observation predates that floor can still fail conflict validation after the fence history is physically reclaimed. The existing background sweeper handles physical reclamation under its own retention, pin, and configuration checks. A retired count reports committed tombstones. Disk space changes after compaction.

## Progress and retries

Apply requires `--apply` and the SHA-256 of the reviewed plan. The CLI verifies the plan against the exact inputs, checks the plan rows against the candidate stream, and rate-limits batches. It uses the plan digest as the identity for a replicated receipt containing the next plan cursor, the last request digest, and cumulative retired and skipped counts. The receipt commits with the retirement writes.

If a response is lost, the client reads the receipt from a settled leader. It accepts an advance only when the cursor and request digest match the pending batch. If the cursor remains at the start of that batch, the client can retry the same request. If the state remains ambiguous or inconsistent, it stops. Restarting with the same plan and digest resumes from replicated progress. The legacy input cursor remains unchanged.

## Validation and rollout

- A full isolated restore of the source capture booted and refused retirement while unresolved transaction records were present. Its safety checks remained enabled.
- A second isolated restore rebuilt the committed data from the same capture with a fresh Raft catalog. The test retired one control fence of known origin through the CLI. Direct Raft proposals for two test fences associated with live logical keys were skipped. All 938 visible logical Redis keys, including 933 sorted sets, had identical names, types, and value digests before and after apply. All 19 source fences selected for inspection remained at their original versions. The source fences classified as 14 protected and 5 unknown on that restore, with none included in the apply plan.
- Automated coverage includes exact capture version matching, a key recreated after planning, backup pin rejection, continuation after leader transfer or an ambiguous response, and conflict validation for a stale transaction after physical fence reclamation.

The [operator runbook](../operations/legacy_redis_fence_gc.md) records input formats, usage, and the live rollout procedure. Start after verifying the post-migration backup and its restore. Begin at one candidate per second with one batch and pause on the documented disk, Raft apply lag, or Redis read-latency thresholds. Every replica must support the legacy entry before apply. Once a legacy entry is in the log, older binaries fail closed on replay. Plan rollback around compatible binaries or the documented restore and replica rejoin procedure.
