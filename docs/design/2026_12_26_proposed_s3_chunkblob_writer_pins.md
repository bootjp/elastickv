# Protect in-flight S3 chunk writes from reclamation

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Problem

For #1254, a PUT can have durable copies of a chunk when another object
drops its last reference to the same SHA. The new payload can predate the
queue entry. If reference publication stalls past the grace period,
the conditional unlink can remove those copies before the PUT publishes
its own reference. A writer can also outlive the orphan scan's grace
period without ever reaching the queue.

## Decisions

Register a replicated, attempt-specific pin under
`!s3|chunkblob-pin|<sha>|<nonce>` before dispatching any local or remote
payload write. A point key per writer lets overlapping attempts release
independently. Stamp each pin with a transaction timestamp from the
coordinator. A failure to establish the pin stops the upload. The same
rule covers single-part PUT, multipart upload and legacy migration.
Pins are internal metadata and are excluded from logical backups.

Keep the existing publication boundaries. Each staged batch and each
migration transaction takes a fresh snapshot after its payload writes.
A short PUT or part upload retains atomic publication of its references,
reference counts and manifest or descriptor. Give this transaction a
fresh fenced read timestamp after registration. For PUT, confirm the
bucket metadata and previous manifest still match the original read
before using its preconditions and cleanup plan. For multipart, read the
bucket generation, upload metadata and previous part at the fresh
snapshot. Keep the immutable attempt version chosen before streaming.
An upload that has already staged all references needs no new snapshot
for the final metadata transaction.

Verify every expected pin at the reference transaction's snapshot and
include its exact key in the OCC read set. Delete the pins in the same
transaction as the chunk references and reference counts. Use a distinct
nonce for each registration, including repeats of one SHA. Preserve the
existing cleanup and unknown-outcome rules. A failure before publication
can leave a pin for collection, just as it can leave bytes. A crash during
a short upload cannot strand a new positive count without its manifest.
The pre-existing cleanup of unpublished full batches is outside this fix.

A writer registers before changing a local payload version. After the
local stat, the queue's conditional transaction must check the pin prefix
for that SHA at the same snapshot as the queue and RC. A pin keeps the
entry in place. The orphan scan must check pins and RC at one snapshot
after listing local versions. Another PUT that starts after either
snapshot must re-anchor the payload, so the existing atomic local
version check prevents an old decision from removing it. Keep the
existing grace, re-anchor and rereference checks.

Reap abandoned pins in bounded pages as part of blob GC, even when
there is no payload or queue entry. Use the GC grace duration and a
coordinator-issued read timestamp. Age alone never authorizes unlinking.
Remove expired pins by a conditional Raft transaction. If expiry wins,
a delayed writer observes a missing pin or conflicts on its read set.
If publication wins, collection sees the reference. An abandoned writer
may have refreshed local bytes after an earlier dereference. When a
zero count still owns a queue entry, move that entry to the expiry
commit in the same transaction. This restarts grace without weakening
the local version check. A failed, malformed
or uncertain pin read must never grant permission to delete bytes.

## Cost and rollout

A new chunk needs a small replicated write before payload fan-out.
Short uploads also need a fresh fenced read before publication. No RPC,
payload, chunkref or RC format changes are required. Version the existing
GC capability to `feature_s3_blob_gc_writer_pins_v1` so old and new
members fall back to the legacy write path when their membership probes
detect a mixed cluster. Capability caches and already admitted requests
outlive a probe. Drain writers and stop collection during mixed-version
rollout or rollback. Only resume when every worker understands the same
protocol.

## Verification

Reproduce the last dereference between payload persistence and reference
publication. Exercise the queue and orphan paths, overlapping writers,
an expired writer resuming after GC, a crash before writing data, a
failed replication, atomic short uploads, multipart and migration. Verify
that mixed-version peer capabilities disable offload after cache
refresh. Check the logical backup filter, run Go tests and lint, and run the scheduled Jepsen stress suite.
