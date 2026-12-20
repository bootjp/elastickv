# Protected V4 range migration and recovery

Status: proposal. This is not an instruction to enable migration on a fixed-CAS cluster.
See [fixed ownership](../operations/mvcc_version_cas.md) and
[split jobs](2026_06_11_implemented_hotspot_split_milestone2_migration.md).

## Implementation status

Protected activation and generation-backed serving are connected. A bounded
one-phase transaction checks imported versions and absence predicates inside
its indexed Raft batch. A prefix delete that intersects a promoted generation
is rejected.

The protected catalog FSM can apply one guarded reservation that splits a
baseline route and marks the right child write-fenced in the catalog. A guarded
ABORT restores the source route while keeping the split boundaries. Protected
apply requires an allocated route counter. A fresh catalog can allocate its
first job when bounded physical probes find no retained job records. A
missing allocator on a catalog with job records requires repair before a
new reservation. The reservation precedes each participant's fence and
history hold. The source store can install a
non-owner certificate in the same batch as an authenticated COMMIT while
retaining the original rows.

Multi-group CAS startup verifies the active V4 policy of each configured data
group. Groups outside the configured catalog authority require scoped
ownership evidence for CAS and versioned reads. Initial fixed-CAS activation
continues to use the single-group path.

The protected proposer can reserve a range and recover the reservation
using the same operation and job identity. Each participant can confirm a
local history hold through its Raft group. The source can fence reads and
writes and record a durable cut after a bounded lock scan.

The source plans every export bracket from retained history at its fenced cut
within the page and generation limits. Its PREPARE reserves checkpoint and
terminal capacity in one indexed batch and records the plan. The target
checks the same plan, reserves all private brackets and their generation
allowances, and records a separate PREPARE in its own Raft group. The V4
ledger stores the original allowances so a retry can recover the exact plan.

The native integration test restarts the source after its PREPARE, recovers
the plan, and prepares the target. It transfers all sealed brackets through
TLS RPC into the target Raft log and commits the catalog route change. It
restarts the target between catalog COMMIT and local publication, then
verifies the source non-owner and reads the transferred version through the
target generation. In fixed ownership mode, the authenticated
`StartSplitMigration` RPC reserves the split through the guarded catalog
lane. The existing runner reads bounded reservation pages, newest first, and
rechecks a bounded set of active jobs at each applied catalog cut. It acquires
history holds in group ID order and advances both Raft PREPAREs. Remote work
uses activated sessions between current catalog Raft voters. The runner
reuses a successful destination while it is still in the catalog configuration. The `MigrationV4` receiver resolves each
checkpoint from independently applied source state before proposing it to
target Raft. The catalog publishes COMMIT after both participants report
matching terminal seals.

The authenticated `AbandonSplitJob` RPC can commit a V4 ABORT. A definitive
capacity rejection or an applied target watermark beyond the frozen source
fence also selects a guarded ABORT. Ambiguous outcomes leave the reservation
available for recovery. On each tick the existing runner scans bounded pages
of ABORT and COMMIT decisions and replays them to
participants for which it hosts the Raft leader. The node can read its catalog
replica at a protected Recovery ReadIndex when the catalog leader is elsewhere.
Each participant gets a separate recovery deadline. A participant records
ABORT with the rollback, releases its history hold, and retires only that
job's private staging and capacity. COMMIT publishes ownership and releases
the hold in one Raft entry. The serving generation retains its own history.
The two participants each earmark space for the terminal receipt when they
acquire their history holds. Full PREPARE exchanges the earmark for the
complete job allowance. The runner reconciles protected ABORT even when
legacy migration opcodes are disabled. Resolve outstanding pre-release V4
jobs before upgrading their participant stores. This includes jobs with only
an acquired history hold, since the old hold format did not earmark an ABORT
receipt, and jobs with legacy PREPARE balances, which lack the original
allowances required to refund quota.
Start and pending work require the peer authentication rollout gate.
Every participant leader must run on a node with an activated catalog
replica. The initial controller profile allows up to sixteen pages and
one MiB of generation data per export bracket. ABORT refunds the reserved
credits after removing private staging. COMMIT retains serving generations
and their applied evidence. The existing exporter rejects an already
promoted route before reserving a second migration.

The cross-node regression starts through the protected distribution RPC,
stages a bracket on the remote target, commits ABORT, and checks capacity
release on both Raft groups. A new split then completes through protected
transfer, catalog COMMIT, and participant publication.

## Invariants

A read token identifies one key, one ownership incarnation and one live MVCC
version. A transferred record keeps its original commit timestamp, TTL and
tombstone. Reusing a timestamp must not make an old token usable, including
after a round trip A -> B -> A. A catalog watcher, an RPC acknowledgement and
a membership index are not ownership proofs.

Keep the fixed-CAS marker. Never delete it, infer that migration is safe from
a disabled flag, or reinterpret an old log entry under a new route. Existing
migration opcodes cannot authorize changes to fixed ownership. Only an
explicitly upgraded protected policy can admit the new operations. Require
the commit timestamp fence in every participant that can serve versioned data.
Keep member additions, joint configurations and external snapshot rewinds
out of this transition. An additional data group must be provisioned as an
independent protected group; a TSO group is not a data destination.

## CAS wire compatibility

An untouched range keeps the timestamp predicate. A promoted V4 range
returns only a scoped version: an eight-byte big-endian commit timestamp
and a 32-byte ownership identifier bound to the key, activation, group
and acquiring job. The identifier is an equality predicate, not an
authorization credential. Job identities cannot be recycled. Refreshing
an unchanged certificate does not create another incarnation.

Send exactly one predicate. A scoped request leaves expected_commit_ts
zero even on internal forwards, so an older receiver cannot silently
execute a timestamp-only compare. Recheck the local owner before and
after reading and again inside indexed apply. A stale owner or unknown
cut is unavailable, never a certified value mismatch. Return a successful
replacement in the same scope. Clients must understand scoped versions
before using CAS on moved ranges.

## Activation and replay

1. Freeze new legacy reservations on the catalog and participant groups.
   Establish a committed catalog inventory with the exact source and target
   lineages, stable configuration and terminal evidence for each legacy job.
   Fail before opening a job on an unmappable hashed attempt receipt.
2. Publish the drain inventory in a dedicated indexed entry. Recheck local
   history, imports, readiness and the catalog fence at the activation cut.
   Require approvals from the exact applied voters and learners, bound to
   the drain attempt and logical MVCC activation. No online signing keys.
3. Upgrade the minimum reader policy, activation proof and applied progress
   in a single durable operation. A reader that cannot enforce the new rules
   must reject the policy. On reopen and snapshot install, verify both
   activations, the terminal inventory, group lineage and applied prefix
   before exposing the candidate or campaigning. Fail closed on orphaned
   records. A snapshot must not remove or replace an established floor.

With the legacy fences in force, place the signed inventory and activation in
`group-<id>.route-request.json` in `ELASTICKV_MVCC_ACTIVATION_DIR`. The
`sign-mvcc-activation --route-scoped --legacy-history-drained` mode signs the
existing exact attempt with the provisioned member key. The runtime submits
the inventory and scoped activation as separate protected Raft proposals.
If the Raft cut moves, keep the legacy fences in force and rebuild the
inventory and approvals at the new cut.

## Cross-group protocol

The catalog is the single decision log. A job records its immutable attempt,
parent descriptor, range, group identities, membership cuts and manifest.
A new leader always reads committed state, never a process-local progress hint.

1. Commit independent history holds, stop new writes to the moving range,
   drain prepared transactions, and take a fenced source cut. Record both
   PREPARE receipts before transfer. Reserve data and control capacity for
   the entire job, including completion and abort, before committing PREPARE.
2. Source Raft records ordered export checkpoints. Send bounded canonical
   pages, including evidence for positions skipped by route projection.
   Target Raft verifies the job, source checkpoint, prior cursor and digests
   against the prepared cut before staging. An ACK follows durable apply.
   A repeated byte-identical page is idempotent; conflicting retries stop.
   Empty brackets require an explicit terminal page. Never promote a seal.
3. Collect terminal evidence for every expected bracket from both groups
   under applied-read barriers. Revalidate the attempt and parent before
   recording READY. Keep the target private and fence both sides across
   the decision. Atomically publish the new catalog routes and COMMIT
   decision using the existing catalog compare-and-set. Do not infer
   commit or abort from an RPC timeout.
4. After COMMIT, install source non-ownership and target ownership under the
   exact decision, with a write floor at least as high as the source fence
   and local watermark. Open serving only after target promotion and the
   local ownership proof commit. Never let a stale source serve via cached
   routing. Keep logical retirement evidence when reclaiming physical rows.
5. Before decision, only a committed ABORT permits discarding staging and
   releasing source holds. After COMMIT, recovery rolls forward only.
   Read each participant at an applied barrier, compare its immutable
   receipt with the decision and repeat only missing idempotent operations.
   Neither an absent receipt nor an unreachable peer means abort.

## Acceptance

Require crash/reopen and snapshot tests at each durable edge, replay of
duplicate and conflicting commands, stale configuration and lineage tests,
and delayed old-owner requests across ownership return. Exercise manual and
automatic split paths on protected voters with kill, pause and partition,
including Redis fence reclamation and live CAS clients. A green legacy split
suite alone does not demonstrate this protocol.
