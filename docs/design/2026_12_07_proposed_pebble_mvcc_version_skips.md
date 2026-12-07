# Skipping resolved MVCC versions in Pebble scans

`ScanAt`, `ScanKeysAt`, and their ordered reverse variants walk physical records even after resolving the visible version of a key. A long version history can dominate a page that returns few keys. The ordered Pebble scan is the common place to eliminate this work for RawKV and protocol adapters.

## Safe seek interval

Pebble orders `key || BE(^timestamp)` bytewise. The interval between two encodings of `key` can contain a different logical key that extends `key`. An unfiltered seek to the end of the version interval would lose that extension.

Pebble records the minimum and maximum physical point-key lengths in each new SST data block. In the inclusive interval from `encodeKey(key, MaxUint64)` to `encodeKey(key, 0)`, a physical record with length `len(key)+8` necessarily starts with `key`. Its logical key is therefore already resolved. A bounded auxiliary iterator can skip blocks whose minimum and maximum both equal that length. A block containing other lengths remains eligible and its records are checked individually. Pebble also keeps SSTables with no such block property eligible. [Pebble iterator options](https://pkg.go.dev/github.com/cockroachdb/pebble/v2@v2.1.7#IterOptions)

After a run of repeated versions, look for the first different physical record within the unresolved portion of the interval, in the original scan direction. Resume the original iterator with `SeekGE` or `SeekLT` at that record, or just outside the interval if exhausted. Bound the probe's linear work so an old SST, memtable, or mixed block can fall back to ordinary iteration. Clone the main iterator for both the probe and exact-key lookup. The clones inherit the same DB sequence number and the same view of the indexed Raft batch.

## Semantics and rollout

Visible-version selection, tombstones, TTL, binary ordering, logical bounds, and prefix recovery at the page tail still use the ordered scanner. Explicit physical-work-limit paths keep their existing iteration and accounting. The new property is produced by ordinary Pebble flush and compaction. Existing SSTs and imported SSTs without the property remain readable and acquire it when Pebble rewrites them. The key encoding, snapshot records, and Raft wire format are unchanged.

## Verification

Compare forward, reverse, and keys-only results against the memory MVCC store with deep histories, nested binary keys inside the seek interval, TTL, tombstones, historical timestamps, and page bounds. Check legacy SSTs without the property, mixed SSTs and memtables, and an indexed batch. Measure fresh ordered scans and dense histories in both directions.

On an Apple M1 Max, two runs per revision of `BenchmarkPebbleScanDeepVersions` used three keys with 4,096 flushed versions each. Forward scan time fell from 691–729 µs/op to 25–27 µs/op. Reverse scan time fell from 827–871 µs/op to 39 µs/op. The 1,024-key, single-version cases in `BenchmarkPebbleScanValuesAtOrdered` measured 135–136 µs/op before and 137–139 µs/op after in forward order, and 329–340 µs/op before and 328–339 µs/op after in reverse order.
