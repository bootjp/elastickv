# Offline MemComparable MVCC migration

Status: implementation in progress

The cluster is stopped for the entire conversion. Each existing data-group
replica is converted locally from v1 physical keys to v2 MemComparable keys.
Raft commands continue to carry logical keys; the format switch does not add
a replicated activation entry or permit a mixed-format running group.

## Operator procedure

1. Stop writes, wait for history promotion, cleanup, and split/export jobs to
   finish, and take a backup of every Raft group directory and encryption
   sidecar. Do not resume jobs with a v1 physical cursor after conversion.
2. Stop **all** replicas. Keep older images stopped and disable automatic
   restarts until the rollout completes.
3. For each stopped replica and data group, run
   `elastickv-mvcc-migrate -group-dir <local-group-dir>`. The command obtains
   exclusive ownership, verifies the snapshot and committed WAL prefix, and
   requires `fsm.db`'s applied index to equal `HardState.Commit`. If the FSM
   is behind, restart the old version to catch up before repeating step 2.
4. The command builds and verifies a separate v2 Pebble DB, then exchanges
   it with the local FSM using a recoverable backup and syncs the parent
   directory. On an
   interrupted exchange, rerun the command before starting the server.
5. Start the new version on all replicas. It requires a v2 FSM by default;
   a local v1 FSM fails startup before constructing its Raft runtime and
   prints the migration command for that group. Verify every replica's
   readiness and data before resuming writes.

The current CLI rejects encrypted MVCC rows and protected WAL groups. An
encrypted or protected group must remain on the old version until offline
resealing, signed evidence, and matching recovery tests are implemented.
Existing replicas with a v1 physical-cursor job in progress cannot use this
procedure. A new learner must receive a compatible v2 snapshot rather than
start from a v1 copy of the FSM.

## Persistence and rollback

The format marker and Pebble comparer must agree. A candidate DB is synced
and verified against all source rows and the local applied index before the
exchange. An interrupted pending exchange recovers the v1 backup; rerunning
the command rebuilds v2. After successful migration, an older binary must
never open the v2 FSM. Rollback requires restoring the entire pre-migration
replica image, including its Raft WAL and snapshot, while the cluster is
stopped.
