# Proposed: reuse the verified native WAL decoder prefix on Save

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Decisions

The synchronized Save path currently decodes every retained record and also
checks the previous physical witness. For a single retained segment, keep
the native CRC, decoded metadata, snapshots, HardState and entry index in
memory alongside the exact boundary that produced them. Only resume decoding
when that boundary matches and the segment set is unchanged. Clone mutable
containers before consuming appended records. Entry payloads remain immutable
and owned by the journal. Resume the native CRC chain at LastRecordEnd.

This is speculative until the existing full previous and next physical hashes,
zero padding, prepared tail, and logical boundary have all been checked. Keep
the serialized writer, fsync, receipt and apply order unchanged. A mismatch
fails the Save. Never serialize decoder state. Startup, checkpoint, rollover,
missing state and multi-segment reads retain full decoding. Costs still include
linear byte hashing and index copying. No change to read consistency.

Compare against full recovery after appends, overwrites and HardState updates.
Reject prior byte changes and damaged tails. Benchmark synchronized Save and
readback separately. Roll back by reverting the optimization with no conversion.

After validating a full scan, rebuild the cached index from only the suffix
after the checkpoint. Drop the per-entry witnesses used by the full scan.
The native CRC and physical witness still cover the full segment. Ordinary
saves preserve the base. Reuse a prior uncommitted projection only after
hashing the disk image and checking protobuf equality at the same offset.
Keep separate copies for changed or new entries. Recovery and checkpoint
do not borrow the previous projection.

## Uncommitted tail benchmark

Darwin arm64, Apple M1 Max, two processors. Each HardState update advances
the term while keeping commit at 2 with 42 MiB of uncommitted payloads.
These are medians of three run means, four saves each. The baseline uses
the same fixture against ad1c626fa. Allocation volume is per operation,
not retained heap size. These short runs do not predict client latency.

    go test ./internal/raftengine/etcd -run '^$' -bench '^BenchmarkMVCCWALUncommitted42MiB$' -benchtime=4x -count=3 -cpu=2

| Projection | ms/save | bytes allocated/save | allocations/save |
| --- | ---: | ---: | ---: |
| Clone entire tail | 120.31 | 151,208,156 | 86,289 |
| Reuse equal entries | 114.54 | 105,963,208 | 43,274 |

## Local validation

Darwin arm64, Apple M1 Max, Go 1.27.5, 42 MiB retained WAL, single
segment, HardState changes, parallel physical hashes enabled for both arms.
Run after other test jobs finished. Median of five run means (8 saves each).

    go test ./internal/raftengine/etcd -run '^$' -bench MVCCWALResumePair -benchtime=8x -count=5 -cpu=2

| Decode | ms/save (five means) | Median ms | Median bytes allocated/save |
| --- | --- | ---: | ---: |
| Full | 105.75, 106.11, 102.76, 111.06, 102.20 | 105.75 | 108680833 |
| Resume | 72.99, 71.22, 65.09, 69.52, 80.73 | 71.22 | 1193327 |

Race tests for MVCCWAL, BaselineWAL and MVCCStartup passed, including
differential replay and mutation rejection. Jepsen harness unit tests passed
(518 tests, 6724 assertions). These are local results only. Production request
latency, multi-segment throughput and a distributed fault campaign remain unmeasured.

## Review constraints

A resumed decoder starts at offset zero relative to the suffix. Give it a
section reader limited to the suffix and report the same length through
FileInfo so the native frame-size check runs before allocating a record.
The absolute end used by zero-tail inspection and physical witnesses remains
LastRecordEnd plus the relative offset. Tests check rejection of a frame
larger than the suffix and identity of unaffected entries across saves.

## Follow-up proposal: move verification off the Raft owner

The [opt-in asynchronous pipeline](2026_12_28_proposed_async_wal_read_safety.md)
now supports ordinary authenticated saves. This section describes the
original proposal. Confirmation remains synchronous within the disk actor. A background scrub alone cannot prove
that the previous prefix still matched at confirmation.

Start with one in-flight Ready per group. After native sync and directory
sync, give a bounded storage worker exclusive ownership of the stable WAL,
the preparation sequence, the prior receipt and the expected generation.
The worker performs the same complete checks and durable confirmation.
The owner can service independent work while waiting. Buffer dependent
messages, apply, Advance and client acknowledgements until successful
completion for exactly that sequence and generation. Serialize appends,
checkpoint, release, rollover, restore and close against the worker. Never
hold a lock needed by the completion handler while awaiting its result.

On an I/O error, verification failure or stale completion, stop publication
and require recovery from the durable journal. A timeout cannot release the
writer or authorize publication. Join the worker before releasing ownership.
Keep ordinary recovery and its full verification for interrupted saves.

This moves scheduling work off the owner but leaves confirmation latency
proportional to the retained bytes. Before adopting it, compare owner queue
delay, verification CPU, save latency, lease renewals and client read/write
p95 against the synchronous path at identical WAL sizes. Exercise power cuts
before and after receipt replacement, delayed completions across term changes,
and concurrent checkpoint and shutdown. Roll back by draining the worker and
returning ownership to the synchronous path. No format change is intended.
