# Opt-in native WAL observer

Run from the ElasticKV root with Python 3.9+ and the repository's Go toolchain.
The pinned etcd v3.7.4 modules must already be in `go env GOMODCACHE`.

```sh
out=$(mktemp -d)
python3 scripts/walobserver/build.py "$out/walobserver"
go test -modfile="$out/walobserver/observer.mod" \
  -overlay="$out/walobserver/overlay.json" \
  go.etcd.io/etcd/server/v3/storage/wal -run TestElasticKVObserved
```

Use both flags on the isolated ElasticKV build or test as well. The builder
checks the selected versions and the digests of the three patched files. It
uses temporary module symlinks because Go forbids direct overlays under
`GOMODCACHE`. The generated modfile, sum and sources stay in the output
directory. The repository and module cache keep their original sources.

`SaveObserved` emits the raw record payload and the exact framed bytes during
the native WAL save. Each callback receives the eventual canonical segment
basename and the start offset. Treat the slices as read-only and consume them
before returning. Callbacks run under the WAL lock, so they must not call
back into that WAL. A callback can abort the save. A successful save confirms
all emitted frames were flushed with matching descriptor offsets and synced,
including commit-only saves. The caller can publish its candidate digest only
after this success and its own validation. After an error the caller recovers
or quarantines the WAL before another append.

Use `SaveObservedFrom` with the validated predecessor HardState and last
index when integrating with a higher-level owner. This supplies the state
and index needed for a cut after reopen, including a snapshot-only tail.
At cut, the observer emits the old segment suffix and the new segment's
native CRC, metadata and nonempty repeated HardState. The observed path
flushes before truncating the old file so that its true end includes the
complete buffered suffix. The normal save path retains its native sync and
cut decisions.

## Run the isolated storage experiment

Use the same temporary directory built above. The ElasticKV activator is
private to package tests. Building a normal server with the overlay alone
does not migrate a replica. Never point an experiment at a live directory.

```sh
go test -modfile="$out/walobserver/observer.mod" \
  -overlay="$out/walobserver/overlay.json" -count=1 -race -v \
  -run '^TestMVCCWALV2' ./internal/raftengine/etcd

go test -modfile="$out/walobserver/observer.mod" \
  -overlay="$out/walobserver/overlay.json" -count=3 -run '^$' \
  -bench '^BenchmarkMVCCWALV2Save$' -benchtime=5x -benchmem \
  ./internal/raftengine/etcd
```

Check that the three-voter and writer tests actually ran. Without the overlay
they skip. The three-voter test uses temporary data and loopback listeners,
moves the leader between two voters, then reopens all replicas. It runs with
both synchronous and asynchronous storage. The readback counter measures
explicit journal verification during save. Startup, recovery, checkpoint
and independent inspection are separate from the ordinary append path.

The benchmark times the native storage call, including preparation, a 4 KiB
entry, HardState, syncs, receipt publication and cleanup. It excludes the
initial fixture, version transition and final recovery check. Each run
starts from the same short history or adds 42 MiB of entry data. The cut
case forces a second segment during setup. The three paths are the existing
v1 verification, v2 with an independent full decode and physical scan on every
save, and v2 with writer observation alone. The v2 control intentionally does
more work than the v1 incremental reader. These timings do not measure Raft
quorum, FSM apply, client operations or a production latency percentile.

## Limits

The [write-path proposal](../../docs/design/2026_12_31_proposed_raft_wal_write_path.md)
defines the rollout requirements. A v2 commit records **expected** bytes.
The corruption tests demonstrate that a later ordinary append can succeed
over damaged storage. A checkpoint verifies the old interval before changing
bases. Redo and restart independently verify the selected bytes. An error
after preparation blocks further saves and apply authorization until recovery.

This prototype retains the existing owner lock and in-memory entry slice.
It does not provide a rate-limited background scrub, quarantine deadlines,
an operator upgrade or downgrade tool, or independent pinning for readers.
Do not deploy it. The full-readback control is for healthy test replicas.
It cannot make a corrupted replica safe.
