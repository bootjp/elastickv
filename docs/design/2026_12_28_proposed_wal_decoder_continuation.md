# Proposed: reuse the verified native WAL decoder prefix on Save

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
