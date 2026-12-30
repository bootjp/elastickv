# Resume WAL decoding across a retained segment set

Extend the journal-local optimization in [Save readback](2026_12_28_proposed_mvcc_wal_save_readback.md).
Preserve the v1 physical witness, native WAL format, recovery path and ordering in
[async WAL read safety](2026_12_28_proposed_async_wal_read_safety.md).

## Save protocol

Cache each decoded file's logical end alongside its path in the journal-owned
image. Bind reuse to the exact previous boundary and ordered retained filenames.
On a cut, changed window or missing cache, run the original full decoder. A cut
therefore pays one full decode. On the next Save, reopen every sealed file,
check its zero padding and hash its logical bytes under the original name and
length. The logical end must coincide with EOF or precede a complete eight-byte
zero length field. Reject a partial header before confirmation, as full recovery
does. Additional zero padding after the header may be unaligned.
Resume the active file from the cached CRC and record end. Compare the
combined old witness before publishing anything. Decode and validate the new
records against the preparation as before. Never fall back on verification
failure. Recovery, restart and checkpoints reconstruct state from disk.

The serialized journal owns the cache. Preserve isolation from the mutable log
projection and copy the map and index slice before applying replacements.
Cost remains linear in physical bytes and live map size but avoids repeated
protobuf decoding of old records. No storage fence or failure latch changes.

## Alternatives

One immutable file per Save would simplify identifying changed files. Native
etcd cuts carry CRC, metadata and HardState and use the next index in the
filename. HardState-only saves can repeat that index. A separate file protocol
needs a monotone generation, durable publication and directory sync, handling
of incomplete files, ordered replay of replacements and snapshot-based pruning.
It also grows inode usage and restart work per Save. Under the current witness
contract every file still needs rereading. Prefer bounded segments. Removing
historical reads would require a separate durability design specifying when
latent corruption is detected, how to quarantine a replica and how to validate
recovery. A periodic scrub alone changes detection timing.

## Checks

Compare resumed saves to independent full recovery after cuts, commit-only
updates and replacements. Reject changed sealed bytes, truncation and nonzero
padding. Exercise the existing blocked-save and recovery tests. Measure the
same synthetic history with and without rollover, including allocations.

## Local measurement

On Apple M1 Max, darwin/arm64, Go 1.27.3, base 252c30c7c, run from
internal/raftengine/etcd:

    go test -run '^$' -bench '^BenchmarkMVCCWALMultiSegmentResume$' -benchtime=10x -count=2 .

With ~42 MiB, 130,000 history entries and a 32 MiB cut, the two full-decode
runs took 144.8 and 122.5 ms per readback. Resume took 40.79 and 44.36 ms.
The control clears the decoder cache on every iteration of the patched binary.
Actual unpatched versus patched allocation was ~140 MB versus ~7.2 MB per
Save. End-to-end Save times varied under concurrent load. These are not
production RPC latency estimates.

A separate filesystem probe used 100 sequential 4 KiB writes per run,
file fsync and directory fsync for both paths, with exclusive creation,
close and rename for separate files. In a quieter repeat the two append
medians were 0.040 and 0.044 ms versus 0.172 and 0.204 ms for separate
files. Under concurrent load append medians varied from 0.067 to 1.84 ms
and separate files from 0.301 to 0.325 ms. This probe excludes WAL decoding
and replay. It does not establish a production throughput ratio.
