# Native WAL observer and offline journal conversion

The release image builds the server with the pinned observer. A new binary
continues to write v1 for every existing v1 group. The writer selection
follows the authenticated local receipt, independently of the MVCC key
format. An ordinary `go build .` lacks the observer and rejects v2.

## Deployment sequence

Build a rollback image with the observer before converting any replicas.
First roll out the dual reader with every receipt still on v1. Use the
[deployment procedure](../../deploy/automation/README.md) for image
qualification and approval. A successful CI build does not qualify the
offline migration. Verify the [release criteria](../../docs/design/2026_12_31_proposed_raft_wal_write_path.md#verification-and-release-criteria)
and rehearse restoration from an independent backup on isolated storage.
Keep the older v1-only image out of automatic rollback after conversion.

For a **stopped** local group, use the same binary, Raft ID, data directory
and independent recovery provision as the server. Confirm encryption is
disabled and no keys or sidecars are required. Check the group and replica
identities against the provision before invoking the command. Protected
groups, learner enrollment, encrypted history, external restores and
received snapshot generations are outside the converter's supported scope.

```sh
out=$(mktemp -d)
bash scripts/walobserver/go.sh build -o "$out/elastickv" .
"$out/elastickv" wal-journal convert --dir "$group_dir" --provision "$provision_dir" \
  --group "$group_id" --raft-id "$raft_id" --unencrypted --direction upgrade
```

Start with one follower. Keep a healthy majority and wait for catch-up,
normal client latency and a completed inspection before proceeding to
another voter. In the logs for the new process, require a
`WAL v2 initial inspection completed` event for each converted
`group_id` and `replica_id`. Its `sequence` and `commit` identify the inspected
prefix. The mode is `background` for a completed pinned scan including
padding, or `exclusive` for full inspection under the storage lock. The
background scan follows the record end of the active segment while appends
continue. After a received snapshot replaces the local WAL, require a fresh
inspection event with the new `generation` before continuing. Check current
health and replication progress separately. A startup
read or an aborted scan cannot emit this event. Stop on any mismatch,
loss of quorum, increasing lag,
unavailable requests or unexpected leader movement. Keep the affected
replica offline on corruption. Never clear a quarantine to continue rollout.

On healthy v2 data, restart the observer-capable server with
`ELASTICKV_WAL_V2_VERIFY_EVERY_SAVE=true` to resume independent verification
on every save. For a binary downgrade, stop the replica and repeat the
conversion command with `--direction rollback`. Verify the old reader
against a disposable copy of the resulting group before resuming. A
received snapshot can make reverse conversion impossible. In that case
retain the dual reader and use a verified rebuild. Do not copy old receipts
over the current WAL or retry with an older server.

## Build the observer for tests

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

Use the same temporary directory built above. The automatic transition
is private to package tests. Never point an experiment at a live directory.

```sh
go test -modfile="$out/walobserver/observer.mod" \
  -overlay="$out/walobserver/overlay.json" -count=1 -race -v \
  -run '^Test(MVCCWALV2|PrivateLabWAL)' ./internal/raftengine/etcd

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

## Inspection limits

An engine using the v2 journal schedules an inspection every
10 seconds. The worker pins the committed interval and targets 32 MiB/s.
It checks active-file padding backwards in rate-limited chunks, bounded by
the current record end under the storage lock. Writes after the pin still
need verification. At 32 MiB of unverified
writes the engine pauses admission and checks the new frames from the last
verified cursor, including any segment transitions and padding. The write
that crosses the limit and the unused file space can bring the read above
32 MiB. This check neither qualifies a replica nor extends the deadline
for inspecting the full history. If a minute elapses without a full check,
the engine pauses admission for a full physical WAL scan. This scan checks
the pinned files against the authenticated receipt without enumerating
snapshots that retention can remove concurrently. Recovery and checkpoints
still validate the snapshot base and replay the WAL. Client operations can
return Unavailable during either pause.

A failed check stops the affected engine and blocks further acknowledgments.
The three-voter test damages one replica and checks that the surviving pair
can commit. Quarantine does not remove or rebuild a member.

The converter takes exclusive ownership of an offline replica,
settles pending recovery, and checks the WAL against native replay. It
archives the current receipt and publishes a new receipt for the current
data, including writes made after upgrade. Rollback can fail if a snapshot
depends on v2, encryption metadata needs separate recovery, or the legacy
reader cannot safely replay a cut. Never restore an archived receipt over
newer writes.

The full-readback benchmark control is for healthy replicas. A successful
storage benchmark alone does not demonstrate a safe rollout.

## Enable quorum write completion

On each replica of an authenticated three-voter MVCC group, deploy a binary
supporting quorum write receipts and use the existing async storage, peer
authentication, WAL v2 and synchronous FSM apply settings. Set
`ELASTICKV_MVCC_QUORUM_WRITE_ROSTER` to the path of a shared read-only JSON file.
An unset variable leaves the ordinary completion path in use. Groups absent
from the file also use ordinary completion. Protected native-admission groups,
joint configurations, and groups with learners do not use quorum completion.

Use each replica's authenticated WAL v2 commit record
(`mvcc-wal.commit` under its Raft data directory) to obtain the numeric
`Binding.Group` and `Binding.Replica` and the 16-byte `Binding.Lineage` and
`Binding.Generation`. Check the records against the deployed group and trust
inventory. Encode the byte arrays as 32 hexadecimal characters, preserving
byte order. The outer object is keyed by the numeric group ID as a string.
Each `voters` object is keyed by numeric replica ID as a string.

```json
{
  "1": {
    "lineage": "01000000000000000000000000000000",
    "voters": {
      "1": "11000000000000000000000000000000",
      "2": "22000000000000000000000000000000",
      "3": "33000000000000000000000000000000"
    }
  }
}
```

The file contains identifiers only. Peer signatures use the existing local
Raft signing keys. The bounded gRPC receipt queue is independent of ordinary
Raft message ordering. Mixed versions, missing receipts and stale pins fall
back to local WAL and normal apply. Installing a received snapshot suspends
receipt participation on that replica. Refresh its pin from the replacement
WAL and restart with the new roster after checking membership and health.

For rollout, distribute the binary first with the option unset. Enable the
same roster on the three nodes using a follower-first rolling restart. To
disable, remove the roster setting and roll the three nodes again. The WAL conversion and binary downgrade procedures above
still apply separately.

## Test quorum write completion on three processes

Using the observer modfile and overlay from above:

```sh
go test -modfile="$out/walobserver/observer.mod" \
  -overlay="$out/walobserver/overlay.json" -count=3 -v \
  -run '^TestMVCCWALV2QuorumWrite$' ./internal/raftengine/etcd
```

The test starts three independent replicas on loopback with separate Raft WAL
and Pebble directories. It uses the real RawKV and TransactionalKV gRPC
handlers and the production gRPC peer receipt path. Test controls delay or
hold the leader WAL append and suppress or replay delivery of receipts.

Followers share a terminal point-write result after authentication of the
WAL v2 committed prefix, successful MVCC apply with sync enabled, and
confirmation of the corresponding MVCC applied index. The leader checks both
follower identities, the WAL generations, the configuration, the exact
entry digest, and the live Raft commit. It compares the later local apply
result with the published result. Reads in this mode use the applied
ReadIndex path and honor the greatest position acknowledged to a writer.
Other results continue through the ordinary proposal completion path.

The test holds the leader WAL append until it observes the early reply and
checks both durability boundaries. The crash case keeps the append held until
the leader process is killed. The normal completion control suppresses follower
results and uses the same engine and read path.
It verifies RPC results and KV state. It checks fallback when one follower
replays its result and the other sends none, then with a stopped follower.
It kills the leader after an RPC has succeeded
while its WAL still precedes the target. It reads that value following an
election and after restarting all three processes. Recorded timings describe
the isolated fault scenarios at low concurrency.
