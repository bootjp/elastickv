# Raft Learner operations

Runbook for attaching a Raft learner replica and promoting it to voter.
Companion to the design doc `docs/design/2026_04_26_implemented_raft_learner.md`.
See [Raft learner availability](design/2026_12_03_proposed_raft_learner_availability.md) for the snapshot scheduling design and isolation test results.

The learner primitive lets you attach a fresh node, let it catch up
on the log, and then promote it to voter — without ever shrinking the
cluster's effective fault tolerance during catch-up. The voter quorum
denominator stays at the existing voter count for the entire catch-up
window because the learner does not vote and is not part of the
ack-tracker majority.

## When to use

- Adding a new replica to an existing cluster.
- Replacing a removed voter with a fresh data dir.
- Bringing up a follower-served-read replica (future work; the learner
  is the storage primitive, the read path is a separate effort).

## Prerequisites

- The new node has a clean Raft data dir (`--raftDataDir`). If the dir
  contains an old engine marker that disagrees with the cluster's
  engine, refuse to reuse it — see `docs/etcd_raft_migration_operations.md`.
- The `raftadmin` CLI binary is available on a host that can reach the
  leader's gRPC port. Either build it (`go build ./cmd/raftadmin`) or
  use the binary shipped with the deployment.
- You know the cluster's leader (e.g. via `raftadmin <leader-addr> leader`).

## Workflow

### 1. Bring up the joining node

Start the node with `--raftJoinAsLearner` set. The flag is an
**operator alarm**, not a consensus-level enforcement:

```sh
go run . \
  --raftId          n4 \
  --address         127.0.0.1:50054 \
  --redisAddress    127.0.0.1:63794 \
  --raftDataDir     /var/lib/elastickv/n4 \
  --raftJoinAsLearner \
  --raftJoinMembers "n1=127.0.0.1:50051,n2=127.0.0.1:50052,n3=127.0.0.1:50053,n4=127.0.0.1:50054"
```

`--raftJoinMembers` is transport discovery only. Unlike
`--raftBootstrapMembers`, it does not create an initial `ConfState` and does
not make the node campaign. The list must describe the current single-group
membership plus the local joiner, include at least one existing remote member,
and match the joiner's `--raftId` and `--address`. It is rejected unless
`--raftJoinAsLearner` is set, and it cannot be combined with any bootstrap
flag.

The joiner will start, register with the gRPC transport, and wait for
the leader to fan out the cluster's `ConfState` — it has no
peer membership of its own yet.

While it waits, the Raft/RaftAdmin port is available so the operator can run
`add_learner` and inspect status. Redis, DynamoDB, S3, and SQS listeners remain
closed until the local ID appears in committed membership, a leader is known,
the local apply index has caught up to its observed commit index, and no
configuration change is pending.

`--raftJoinAsLearner` does *not* prevent the leader from issuing an
`AddVoter` for this node. If that happens (operator typo, runaway
script), the joiner's apply loop detects the role mismatch
post-apply, emits an `ERROR`-level structured log
(`etcd raft join-as-learner alarm: local node was added as voter`)
and bumps `JoinRoleViolationCount`. The node keeps running — by the
time the conf change has applied, it already counts toward the voter
quorum, and shutting down would shrink fault tolerance. The operator
remediation is to remove and re-add the node correctly.

### 2. Attach as learner against the leader

From the operator host:

```sh
raftadmin <leader-addr> add_learner <id> <address> [previous_index]
```

Concrete example:

```sh
raftadmin 127.0.0.1:50051 add_learner n4 127.0.0.1:50054
```

The leader proposes a `ConfChangeAddLearnerNode`. The learner enters
`ConfState.Learners`, the existing voters' quorum size is **unchanged**,
and the leader starts replicating log entries (and snapshots, if the
joiner is far behind) over the existing gRPC raft transport.

The optional `previous_index` is the leader's expected current
configuration index. Pass it when scripting back-to-back conf changes
to fail fast on stale plans; pass `0` (or omit) to skip the check.

### 3. Verify the learner is attached

```sh
raftadmin <leader-addr> configuration
```

The output now lists the learner with `suffrage: "learner"`:

```text
servers {
  id: "n1"
  address: "127.0.0.1:50051"
  suffrage: "voter"
}
servers {
  id: "n2"
  address: "127.0.0.1:50052"
  suffrage: "voter"
}
servers {
  id: "n3"
  address: "127.0.0.1:50053"
  suffrage: "voter"
}
servers {
  id: "n4"
  address: "127.0.0.1:50054"
  suffrage: "learner"
}
```

The learner does not appear in `Status.NumPeers` calculations as a
voter; it does appear in `Configuration().Servers`.

### 4. Wait for the learner to catch up

Poll the leader's `Status` and the learner's own `Status` until the
learner's `applied_index` is close to the leader's `commit_index`:

```sh
LEADER_COMMIT=$(raftadmin <leader-addr> status | awk '/^commit_index:/{print $2}')
LEARNER_APPLIED=$(raftadmin <learner-addr> status | awk '/^applied_index:/{print $2}')
```

A reasonable rule of thumb is "applied within N entries of leader
commit" — choose N based on how aggressively new writes are landing.
For a quiet cluster, applied == commit is achievable in seconds; for
a busy cluster, allow more slack.

### 5. Promote the learner to voter

```sh
raftadmin <leader-addr> promote_learner <id> [previous_index] [min_applied_index] [skip_min_applied_check]
```

The recommended invocation **always** passes a non-zero
`min_applied_index`:

```sh
LEADER_COMMIT=$(...)              # latest leader commit_index
raftadmin 127.0.0.1:50051 promote_learner n4 0 ${LEADER_COMMIT}
```

The leader checks that the target is a learner and chooses the greater of
`min_applied_index` and the current configuration index. Both the leader's
replication match and the learner's own applied index must reach that cut.
The learner status is queried outside the Raft loop. Before proposing, the
leader rechecks the term, configuration index, and replication progress.
Retry `FailedPrecondition` as the learner catches up.

For an unprotected MVCC group with Raft peer authentication, promotion also
waits for a signed applied-index response from **every predecessor voter** at
or beyond the learner-add configuration. Upgrade all voters before promoting;
an older binary does not send this response. If a voter is permanently lost,
remove it through Raft membership while a quorum remains, then retry the
promotion against the new voter roster. Keep the predecessor voters available
until the promoted member has received its signed promotion grant and the
remaining voters have applied the promotion. A learner added before upgrade
can use its recorded participation even when the original add entry has been
compacted, but only after the upgraded voters have established this cut.

Pass a nonzero `min_applied_index` in regular operation. The existing
`skip_min_applied_check=true` flag permits omitting the caller's minimum.
When the caller omits the minimum, the leader uses its observed commit index.

After a successful promote, `raftadmin configuration` shows the peer
with `suffrage: "voter"` and the cluster's voter count has grown by
one.

Restart the promoted node without `--raftJoinAsLearner` and
`--raftJoinMembers`. Its committed `ConfState` and peer inventory are now
durable in the Raft snapshot/WAL and `etcd-raft-peers.bin`; normal restart must
use that state rather than the temporary join intent.

### 6. Sanity checks after promotion

- `raftadmin configuration` lists the new voter.
- `raftadmin state` on the new voter reports `state: FOLLOWER` (or
  `LEADER` if it later wins an election).
- A `Propose` against the leader still commits — write traffic is
  uninterrupted by the membership change.

## Replacing a voter with a fresh data dir

Do not erase a voter and run a normal deploy. A wiped node no longer has the
Raft WAL, snapshot, or `etcd-raft-peers.bin` that identify the committed
cluster. The normal startup guard intentionally refuses to self-bootstrap in
that state.

Use this order for a replacement that keeps the same Raft ID:

1. Fence the old process or VM so the old and replacement instances cannot run
   concurrently with the same Raft ID.
2. Verify the remaining voters have a leader and can commit a configuration
   change. Run `remove_server <id>` against that leader and wait until the ID
   disappears from `configuration`.
3. Stop the target container and erase or archive only that node's Raft data
   directory. Never wipe more than one replacement target at a time.
4. Start the target with `--raftJoinAsLearner` and `--raftJoinMembers`, then
   follow the add, catch-up, and promote steps above.
5. Restart the promoted node without the two join flags and verify a write can
   commit.

For `scripts/rolling-update.sh`, step 4 can be expressed without copying peer
metadata by selecting exactly one rollout node:

```sh
ROLLING_ORDER=n4 RAFT_JOIN_NODE=n4 ./scripts/rolling-update.sh
```

The script derives `--raftJoinMembers` from `NODES` and rejects a join rollout
that contains another node. After promotion, clear `RAFT_JOIN_NODE` and run the
same single-node rollout once more to remove the temporary join flags.

For recurring production replacements, use the fenced, resumable wrapper
instead of issuing those steps independently:

```sh
TARGET_NODE=n4 \
REPLACEMENT_CONFIRM=n4 \
ROLLING_UPDATE_ENV_FILE=/path/to/deploy.env \
REPLACEMENT_FENCE_COMMAND='fence-n4-and-block-raft' \
REPLACEMENT_VERIFY_COMMAND='verify-a-real-write-and-read' \
./scripts/raft-member-replace.sh --execute
```

Run the same command with `--dry-run` first. The wrapper verifies surviving
quorum before fencing, records the complete member signature and
`configuration_index`, records a non-zero learner catch-up floor, restarts
without join flags, and requires the application verification command to
succeed. Any unrelated membership change aborts the operation. It supports one
Raft group with a surviving quorum; it is not a forced no-quorum recovery tool.
Supply `TARGET_NODE` and all `REPLACEMENT_*` values on the invocation, not in
`deploy.env`; the deployment env is inventory only. A retained completed state
file is audit evidence, so archive it or choose a new state path for a later
incident.
See
`docs/design/2026_07_18_implemented_fenced_raft_member_replacement.md` for the
state machine, fencing contract, and failure handling.

## Removing a learner

If a learner needs to be detached (e.g., the operator decided not to
promote, or the node is being decommissioned), use the existing
`remove_server` command. There is no learner-specific RemoveLearner
RPC; etcd/raft uses `ConfChangeRemoveNode` for both voters and
learners.

```sh
raftadmin <leader-addr> remove_server <id>
```

The voter quorum is unchanged because the removed peer was never a
voter.

## Common errors

| Error | Cause | Remediation |
|-------|-------|-------------|
| `add learner: rpc error: ... not leader` | The address is not currently leader. | Re-issue against `raftadmin leader`. |
| `promote learner: rpc error: ... target is not a learner` | The peer is already a voter, or the ID is wrong. | Verify with `raftadmin configuration`. |
| `promote learner: rpc error: ... target has not caught up to min_applied_index` | Learner is still replicating. | Wait and retry; lower `min_applied_index` only if you understand the safety implication. |
| `promote learner: rpc error: ... target has no leader-side progress entry` | The learner is not in the leader's `Progress` map (e.g., raft has not yet processed the AddLearner). | Confirm the prior `add_learner` was committed via `configuration` before issuing `promote_learner`. |
| `add learner: rpc error: ... has too many pending config changes` | A previous conf change is still in flight. | Wait for it to commit; retry. |
| `flag --raftJoinMembers requires --raftJoinAsLearner` | Join discovery was configured without learner intent. | Pass both flags for a fresh join, or neither for a normal restart. |
| `flag --raftJoinMembers cannot be combined with raft bootstrap flags` | Join and new-cluster creation were requested together. | Remove every bootstrap flag; a replacement joins the surviving cluster. |
| `conf state node id=...: etcd raft peer address is required` | The join list omitted a voter or learner present in the authoritative `ConfState`. | Stop the joiner and restart it with the complete current member inventory plus its own ID/address. Do not insert an empty or guessed address. |

## Snapshot scheduling and rolling updates

On an updated node, membership changes sync the committed WAL entry and
persist the peer inventory before reporting completion. Recovery replays
configurations that follow the latest durable snapshot. Log compaction
follows durable snapshot publication. Voter readiness follows applied
membership, local progress, and leader contact during catch-up.

When Raft needs a snapshot for a peer, the leader can reuse a durable
snapshot that covers the peer's current membership and whose members
are available in discovery. Otherwise the leader pins its applied FSM
prefix and serializes it in its background snapshot worker. It uses the
store's configured snapshot format. Promotion and removal do not trigger full checkpoint generation.
Snapshot generation is limited to one job per group, with catch-up
payload writes paced at 128 MiB/s. Each group allows one outbound and one
inbound snapshot stream, with outbound reads paced at 128 MiB/s. A failed
transfer retries the published snapshot after a delay. A leadership
change cancels the former leader's outbound stream.

### Upgrading authenticated MVCC snapshot transport

Use a coordinated maintenance window for authenticated MVCC groups without
protected membership when crossing the `SendSnapshotWithRoutes` boundary.
Each upgraded process validates its roster after replaying committed WAL
entries and before opening Raft ingress. A replica with a stale roster can then receive the log entries or
snapshot that bring it up to date. Full snapshots use
`SendSnapshotWithRoutes` and require a signed peer inventory. A snapshot
from an older binary cannot cross this transport boundary.

Before proposing a membership change, the upgraded leader checks every
enrolled voter and learner that will remain in the group, plus any voter
being added directly. Each remote listener must sign a fresh challenge for
its group and member identity.
Continuing members are probed at the same verified endpoint Raft uses, when
one is known. When `AddVoter` or `AddLearner` supplies a listener for a
continuing member, the leader probes the proposed address. Once the change
commits, it supersedes verified routes from that term or earlier. An
address-less retry retains the verified route.
The leader checks the signature against the group's configured Raft peer key
and lineage and rechecks its term, configuration, and probe targets before
proposing.
A removal can proceed while the target is offline if every remaining
member passes. A newly added learner can start after admission, but must
pass the check before subsequent changes that retain it.

1. Pause client traffic and membership changes. Record a committed index and
   the direct Raft listener of every voter and learner in each affected group.
   Allow healthy replicas to apply through that index before stopping them.
2. Stop the old processes. Upgrade all affected replicas and restart them
   with their existing data directories while traffic remains paused.
3. Challenge each recorded listener with `CheckSnapshotRoutes` using its
   numeric group and Raft member IDs. Treat any failed or missing probe as
   a deployment failure. Old binaries return `Unimplemented`, endpoints
   in another mode or with a different identity return `FailedPrecondition`,
   and endpoints still recovering return `Unavailable`. After every probe
   passes, verify a leader is elected and every replica has applied through
   the recorded index before resuming traffic and membership changes.

Run the following gate from the repository root with a trusted endpoint list
covering all affected voters and learners. Each line contains a group ID,
a numeric Raft member ID, and a direct Raft address, separated by whitespace.
This example checks the returned identity and challenge on trusted plaintext
listeners. For TLS listeners, replace `-plaintext` with their transport
credentials.

```bash
set -euo pipefail
: "${RAFT_ENDPOINTS_FILE:?Set to the complete per-group Raft endpoint list}"
test -s "$RAFT_ENDPOINTS_FILE"
while read -r group member endpoint extra || [ -n "$group" ]; do
  test -n "$group" && test -n "$member" && test -n "$endpoint" && test -z "$extra" || exit 1
  nonce=$(openssl rand -base64 32)
  request=$(jq -nc --arg group "$group" --arg member "$member" --arg nonce "$nonce" \
    '{groupId: $group, memberId: $member, nonce: $nonce}')
  grpcurl -max-time 5 -plaintext -import-path proto -proto etcd_raft.proto \
    -d "$request" "$endpoint" EtcdRaft/CheckSnapshotRoutes |
    jq -e --arg group "$group" --arg member "$member" --arg nonce "$nonce" \
      '((.groupId // "0") | tostring) == $group and (.memberId | tostring) == $member and
       .nonce == $nonce and (.signature | length == 88)' > /dev/null
done < "$RAFT_ENDPOINTS_FILE"
```

New peer IDs are limited to 256 bytes and addresses to 512 bytes. Existing
IDs can use the persisted per-ID limit of 1 MiB. Inventories must fit 1,024
peers and the receiver's 4 MiB WAL snapshot inventory limit, including marker
overhead. Startup rejects a roster that remains oversized after local recovery, and the
leader checks the entire prospective inventory before adding or updating any member.
That admission check budgets 512 address bytes for every member so the roster
can be applied or restored with any permitted local aliases.
Use the previous release to reduce an oversized committed roster or shorten
member routes through normal membership operations before retrying the upgrade.

A voter can verify a leader's newer endpoint before it applies an earlier
address change for that leader. The receiver writes the verified endpoint
and term to its local WAL HardState. This keeps the route in the same
durability stream as the Raft term and the committed address fence, across
both WAL replay and checkpoints. The receiver signs the record for its
own replica and lineage. The authenticated WAL journal also covers the
record in its HardState digest. Replicated snapshots carry the committed
address fence and roster.

A provisional sender endpoint can become durable on either initial join
or later snapshot catch-up. After applying the committed tail, the receiver
checks the signed endpoint against the candidate's voter roster, participation,
enrollment and address fences. It seals the verified endpoint in the
candidate WAL before the FSM generation exchange.

An accepted append can carry the sender's signed endpoint before the
promotion commits. The receiver stores it in the local WAL as a pending
route tied to the promotion entry's index, term, type and digest. On restart,
the receiver checks the pending route against its recovered enrollment and
log. A commit-only heartbeat can then activate the route if that exact
promotion commits. Replacing the entry discards the pending route.

Before starting elections, a recovering voter checks the route against
the recovered member ID, pinned sender key, enrollment and committed
address fence. The verified endpoint can override the committed fallback
only when its term is newer than the fence. Snapshots also carry the
enrollment fence, which retires old routes after a remove and re-add
even when the member reuses its ID and key. An enrollment fence leaves
the local listener and its advertised address under the existing local
address rules.
Each receiver retains at most one route record per peer. Route
records authenticated by a previous local signing key require the
original recovery trust configuration to reopen.

An older voter still takes a synchronous snapshot when applying a
configuration change, so finish rolling the voters before doing a
large learner join. Before rolling a voter back to a version with the
synchronous configuration path, verify its local durable snapshot covers
its latest configuration index. This ensures that the older binary has a
complete membership and address inventory at its recovery boundary.
Pause learner additions, removals, and promotions from the first voter
rollback until every voter has been upgraded again. The older binary cannot
record the exact learner-add identity required by the new sender protocol;
an add made during this interval can leave the learner unable to promote after
re-upgrade, even if the older voter has applied the add. If a membership
change is required, finish re-upgrading all voters first.

## Observability

- `JoinRoleViolationCount` (process-wide counter): bumped each time
  the post-apply alarm fires for a node booted with
  `--raftJoinAsLearner` that finds itself in `ConfState.Voters`.
  Surfaced via `internal/raftengine/etcd.JoinRoleViolationCount()`.
- `raftadmin configuration` is the operator-readable view of suffrage
  for every member of the cluster.

## What this workflow does **not** do

- **Cold-bootstrap a learner-only cluster.** Bootstrap requires at
  least one voter to win an uncontested first election. A learner-only
  bootstrap configuration is rejected at startup.
- **Auto-promotion.** The engine never promotes a learner on its own.
  Promotion is always an explicit operator action via
  `promote_learner`.
- **Serve linearizable reads from the learner.** Today
  `LinearizableRead` on a learner returns `ErrNotLeader` and the
  caller must forward to the leader. Follower-served reads are an
  explicit non-goal of this milestone and will be addressed in a
  separate proposal.
- **Recover a cluster that has lost quorum.** Join members are only transport
  discovery for attaching to a live leader; they are not a force-new-cluster
  or quorum-recovery mechanism.
- **Join multiple Raft groups.** The first implementation is single-group. A
  future per-group join inventory must preserve the same bootstrap separation.
