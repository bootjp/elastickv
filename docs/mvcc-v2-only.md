# MVCC v2 storage cutoff

The first build containing this change requires the Pebble comparer
`elastickv.mvcc.memcomparable.v2` and the matching `ELASTICKV-MVCC-FORMAT`
record. It writes checksummed `EKVPBBL2` snapshots. There is no mixed-format
grace period in this build. The reference v1-capable revision is
`a53eb217c39d1d195c0e3e033fd7a890f2a3336b`. Keep its source, binary and
verification material until every delayed replica and retained backup has been
accounted for. No release tag or production rollout is implied.

## Before upgrading

1. Inventory voting replicas, learners and stopped volumes for each group.
   Record comparer, format, activation (if migrated), applied index, lineage,
   configuration, commit, WAL and snapshot generation, sidecars and any
   pending replay record. Finish outstanding history jobs and exports with
   the previous binary. Restart exports from the beginning on v2.
2. Stop writers and take a consistent offline copy of the entire group,
   including sibling restore state, WAL, snapshots, signer configuration and
   encryption sidecar. Keep the authoritative nonce ledger outside rollback
   storage. Never clone an active writer or reuse an epoch.
3. On an isolated copy, verify a restart from a matching v2 snapshot and WAL.
   Check the committed index, membership, representative keys, TTLs and
   history holds. Retain the original backup until the drill passes.
   A running node alone provides no evidence about offline replicas.

### Inspect one offline group

On Linux or macOS, run the inventory as a separate process on a trusted,
isolated **stopped copy**. Point `GROUP` at the directory containing
`raft-engine`, `wal` and `fsm.db`. Put the executable and report outside
the copy. Preserve the original volume. Supply a real directory, without
symbolic links, hard links or concurrent writers. The existing WAL files
and `fsm.db/LOCK` must permit the operating system's exclusive locks.

```sh
go build -o /tmp/elastickv-mvcc-inventory ./cmd/elastickv-mvcc-inventory
/tmp/elastickv-mvcc-inventory --raft-data-dir "$GROUP" > "$REPORT"
```

Record the group, machine, member and backup ID alongside each report.
The JSON version is 1. IDs, indexes and terms are decimal strings.
`files` describes local artifacts, `raft` the selected snapshot and
committed WAL prefix, and `fsm` the durable Pebble state. The scan reads
retained Pebble versions for encryption indicators. Allow time for a full
database read. Use a physical path without symbolic links. Missing sections
or fields are unknown. A missing activation can be normal for fresh v2
data. A missing configuration index means its original epoch could not
be reconstructed. Compare membership and committed entries at the same
cut. Compare `committed_sha256` only for copies with the same snapshot
position, matching `base_sha256` and equal commit index. The base includes
WAL metadata, which can bind a specific node ID, and the selected snapshot.
Different base or physical WAL digests across members do not by themselves
establish divergence. Compare the logical state in the restore drill.

- Exit 0 means this local inspection found no blockers. Complete every
  `external_checks` item separately, including the release interval,
  other copies and older retained snapshots, backups and exports.
- Exit 1 means stop and inspect `blockers`. Treat an incomplete report
  as a failure. Resolve pending publications using the matching recovery
  procedure on a different copy. A durable index behind commit
  (`replay_required`) can include Raft-only entries. Run the replay drill
  and compare state. An index ahead of commit requires investigation.
  Preserve all copies and evidence. Never edit markers to clear a blocker.
- Exit 2 means invalid arguments. Use `--help` for usage.

The tool takes no keys. It cannot authenticate signed evidence, receipts,
writer epochs or encryption sidecars. Those cases require separate
verification even if every file is present. It reads the active WAL into
memory and streams referenced FSM payloads. Inline Raft snapshots are read
into memory, including retained snapshots examined during selection. Size
the inspection host for the retained WAL and inline snapshot sizes. The
offline reader rejects trees over 65,536 entries or
256 MiB of Pebble logs. Stop on a failed check and keep the original data.
An inventory alone never authorizes startup, pruning, downgrade or rollout.

## Delayed replicas and old backups

From a full checkout, run the following commands to exercise the pinned
migration fixtures and build the previous executable at a new path.

```sh
bash scripts/mvcc-offline.sh test
bash scripts/mvcc-offline.sh build /tmp/elastickv-v1
```

Use the pinned executable in isolation with the original configuration and
exclusive ownership of the restored directory. Restore v1 snapshots with
that executable. Recover the committed Raft prefix and complete the
[activation procedure](design/2026_12_11_proposed_memcomparable_mvcc_keys.md)
on that version. After activation, stop the replica and provision the
recovery receipt for its exact group and member.

```sh
/tmp/elastickv-v1 provision-mvcc-recovery --raft-data-dir "$GROUP" \
  --raft-id "$MEMBER" --provision-dir "$PROVISION"
/tmp/elastickv-v1 provision-mvcc-recovery --help
```

Supply the original protected peer configuration for protected groups.
For encrypted groups supply the matching encryption sidecar and KEK source,
reserved writers, authorized reseal configuration and continuous nonce ledger.
Stop if any of this evidence is missing. When enrolling a native v2 protected
group with the v2-only binary, rerun the same provisioning command against the
same stopped group and provision directory if it is interrupted. The command
verifies the saved receipt and any signed proof before completing publication.
For legacy conversion, set
`ELASTICKV_MVCC_RECOVERY_PROVISION_DIR` to the independent provision directory
and restart with the pinned binary to complete conversion. Check the signed
evidence, generation, durable activation and applied index after another
restart. Create and verify a new v2 snapshot with the committed WAL suffix.
Only then stop the old process and switch binaries with the same recovery
configuration. Never rename a candidate by hand or fabricate a format marker.

After the storage encryption cutover, external restores require snapshots
with authenticated encrypted values. A logical snapshot with cleartext values
is rejected before it can replace the destination.

## First provisioning and Raft snapshots

Before compacting the activation entry on any voter, confirm that every
replica has applied it and retain a stopped copy of each replica's WAL.
After local activation, the replica postpones local checkpoints and rejects
incoming snapshots until it restarts with its own recovery receipt. Provision
promptly to bound WAL growth. Restarting without the receipt fails closed.

A voter that missed activation entirely cannot use a newer snapshot as a
substitute for its own activation log entry. If it first encounters activation
inside a received snapshot, Raft has already accepted the message in memory.
The engine stops before publishing the candidate or advancing the durable WAL
base. Preserve the original data directory. Recover the activation entry from
retained Raft logs before provisioning. If the entry is unavailable, ordinary
groups can replace the replica through authenticated learner enrollment.
For protected groups, recover from retained evidence or use a separately
authorized recovery procedure. Learner enrollment alone does not authorize
promotion or removal of a protected voter.
Do not copy another member's recovery receipt.

## Rollback

There is no in-place downgrade to v1. Before admitting new writes, the
original stopped image and matching old binary can be restored together
with fresh authorized encryption epochs. After new commits, reverting to
that image would discard writes. Recover forward using a verified v2
snapshot and WAL instead. Keep protected proof files and replay receipts
with their group. Pending publications must finish on the pinned version.
