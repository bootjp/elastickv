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
local stat, check the pin prefix before reading the queue and RC in the
conditional transaction. A pin keeps the entry in place. The orphan
scan may keep a positive count immediately. Before accepting a zero or
missing count it must check for a pin and then read the count again.
Use one fenced timestamp. A shard can finish applying a publication
below the global watermark between two reads. Checking the pin first
ensures a subsequent read sees the committed count when a publication
has consumed the pin. A later upload must re-anchor the payload, so the
atomic local version check prevents an older decision from unlinking it.

Reap abandoned pins in bounded pages as part of blob GC, even when
there is no payload or queue entry. Age pins against a fresh coordinator
timestamp so a quiet cluster can retire the last registration. Reap
only tickets strictly older than the grace window. A writer whose read
timestamp already admits expiry must fail even if a lagging shard still
serves the ticket. A later expiry conflicts with the publication's OCC
read set. Retain malformed pins, report the error and continue aging
unrelated pins and queue entries.

Expiry only deletes the exact pins. It must never rewrite counts using
an older snapshot. A payload re-anchored after an earlier dereference
can outlive a failed writer. A pin-aware sweeper can reclaim this newer
version once the payload itself has served a full grace window, the
conditional Raft transaction finds no pins and confirms the count is
still zero, and the local version remains unchanged.

## Cost and rollout

A new chunk needs a small replicated write before payload fan-out.
Short uploads also need a fresh fenced read before publication. No RPC,
payload, chunkref or RC format changes are required. Version the existing
GC capability to `feature_s3_blob_gc_writer_pins_v1` so old and new
members fall back to the legacy write path when their membership probes
detect a mixed cluster. Capability caches and already admitted requests
outlive a probe. Drain writers and stop collection before mixing versions on
upgrade. Resume only on a homogeneous cluster.

## Roll back to a release without writer pins

Draining uploads alone can leave a replicated ticket after a failed
peer write or an interrupted publication. Older collectors cannot retire
these records. Complete the following steps **before** installing the
first old binary.

1. Keep the pin-aware binaries and blob GC running. Block new S3
   mutations on every ingress, stop legacy blob migration and drain
   in-flight uploads, multipart operations, migrations and their retries.
   Keep the write barrier in place throughout the handoff.
2. Leave time for the last abandoned registration to become **strictly**
   older than the one-hour grace period and for a subsequent sweep
   (normally every five minutes). No payload or queue entry is needed.
   Active tickets, a conflicting transaction or an interrupted pass can
   leave rows behind. Elapsed time or a successful pass alone cannot
   establish that the namespace is empty.
3. Check the latest committed state from a healthy pin-aware node. From
   the repository root, set `endpoint` to its gRPC address and the Bash
   array `transport` to the normal authorized grpcurl transport options.
   Run this read-only check with stable routing. The encoded bounds cover
   exactly the prefix `!s3|chunkblob-pin|`. Omit the group and timestamp
   to read the current snapshot across data groups.

   ```bash
   set -o pipefail
   grpcurl "${transport[@]}" -proto proto/service.proto -emit-defaults \
     -d '{"startKey":"IXMzfGNodW5rYmxvYi1waW58","endKey":"IXMzfGNodW5rYmxvYi1waW59","keysOnly":true,"limit":"1"}' \
     "$endpoint" RawKV/RawScanAt |
     jq -e '(.kv == []) and (.hasNext == false)'
   ```

4. Proceed only if the pipeline exits zero and prints `true`. Any row,
   continuation, unavailable endpoint or scan error blocks the downgrade.
   Repeat the check after another sweep. If GC reports a malformed pin,
   keep the new release in place and investigate the retained metadata.
   Do not delete tickets by hand or infer absence from a logical backup,
   which excludes pins.
5. With writers still drained, stop blob collection on all members before
   mixing binaries. Keep offload and migration disabled during the
   transition. After the fleet is homogeneous, resume only the features
   supported by that release. An old collector has no writer protection.

## Verification

Reproduce the last dereference between payload persistence and reference
publication. Exercise the queue and orphan paths, overlapping writers,
an expired writer resuming after GC, a crash before writing data, a
failed replication, atomic short uploads, multipart and migration. Verify
that mixed-version peer capabilities disable offload after cache
refresh. Check the logical backup filter, run Go tests and lint, and
run the scheduled Jepsen stress suite. TestS3BlobWriterPinRollbackScan
checks that a recent registration and a malformed row both block the
rollback probe, and that retired tickets disappear from a fresh scan.
