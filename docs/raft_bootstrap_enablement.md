# Existing-cluster bootstrap enablement

Author: bootjp

This procedure is an explicit, offline accepted-baseline migration. It does not
prove historical serializability or repair replicas that already disagree.
Do not delete member data, rebootstrap a voting identity, or select a maximum
watermark to force disagreeing probes to match.

## Scope And Verification Status

The offline procedure accepts plaintext native state and, with explicit
verified historical keys, encrypted data-group state. Plaintext support also
covers dedicated TSO group zero; the latter reconstructs its
complete legacy scalar state from the verified original snapshot/WAL backup
and explicitly initializes `tso-control.db`. Runtime does not automatically
import legacy TSO snapshots into a missing control database. Resume verifies
the original backup, not the already transformed target as a new baseline.

Protected Redis wire `MULTI`/`EXEC`/`DISCARD` has receiver-owned queue and
execution support; it is no longer categorically refused. The encryption
runtime supports the exact local startup recipe requested by
`--encryptionRotateOnStartup` and authenticated external `EncryptionAdmin.RotateDEK`,
with an already active storage envelope.
Inactive storage-envelope configurations are synchronously unsupported before
worker startup, including inactive-key registration. Raft envelope activation
and multigroup profiles must still pass the existing namespace/runtime scope
validation; this recipe grants no exception. Its supervisor/installed-projection
wiring is implemented and verified for the single-data-group active storage
and Raft envelope profile described below. This is not authorization for
arbitrary enable or bootstrap RPCs; those remain fail-closed. External rotation
requires the local full node identity, pinned purpose epoch, ADMIN bearer and
verified client mTLS; startup credentials cannot authorize it. Do not infer availability
of that profile from helper tests or bypass a closed gate to force startup.

Rotation requires fresh AES key material, distinct from every retained DEK
under any other ID or purpose, including inactive historical keys. A different
KEK envelope is not proof of different material. Both request planning and
Raft apply enforce this before installing keys or changing sidecar/registry
state. Exact active-request retries still reconcile without a new proposal;
historical exact requests cannot reactivate a superseded key. Unavailable
historical key material fails verification rather than bypassing this check.

Encrypted offline migration authenticates the complete logical data history,
retained WAL and native row-stream snapshots without reencrypting source bytes.
Encrypted scalar TSO migration remains unsupported. A plaintext baseline with
committed but inactive DEK metadata is not an encrypted source.
Cold seed, missing-state replacement and arbitrary protected membership
reconfiguration remain out of scope. Selected plaintext native snapshot
catch-up/restart regressions do not certify the full v5 snapshot/journal
protocol. Integration tests do not establish historical correctness or
production operation; final composed review and CI remain required.

## Preconditions

- Stop writes, drain prepared transactions and maintenance, then stop every
  member of every affected group. Retain an independently verified backup.
- Preserve the original cluster UUID, group IDs, member IDs, addresses, TLS
  SPKI pins, full role roster, WAL, snapshots, term and vote.
- Use a fresh nonzero 32-digit lowercase hexadecimal operation ID per group.
  Reuse that ID only when resuming that same migration.
- The accepted-baseline source uses an already populated replicated catalog.
  Encrypted data groups require the explicit offline context described below;
  startup rotation is not a substitute for that verification. Preserve any
  committed inactive DEK metadata and its required key material unchanged.
  Unsupported encryption profiles fail closed. Membership reconfiguration and
  lost-state replacement require separate protocols; this procedure does not
  authorize them.
- Use canonical absolute paths. Keep artifacts outside the source data tree.
  Commands refuse overwriting existing output artifacts.
- Keep encryption sidecars, KEK access and original full writer identities
  alongside the retained migration/restart artifacts when encryption is
  configured. Missing or inconsistent durable/installed state is not repaired
  by deleting a sidecar, registering a new identity or relaxing admission.

## Observe And Agree

For encrypted data-group sources, supply `--encryption-sidecar=/absolute/path`
and exactly one of `--encryption-kek-file=/absolute/path` or
`--encryption-kek-uri=...` to every source-reading `probe`, `inspect`, `prepare`,
`resume` and `attest` invocation. Keep the KEK file outside the source tree and
backup image. These options have no runtime-global or environment-only fallback.
Retain all historical DEKs, including keys referenced only by old snapshots or
WAL entries. The sidecar must match the durable checkpoint and active writer
registration; it remains unchanged throughout migration. Different ciphertext
encodings are normalized only for authenticated logical comparison. Preparation
and resume separately require exact preservation of the original physical rows,
WAL and snapshot bytes. No nonce or epoch is allocated by the offline decoder.

Create independently reviewed `pins.json` with `version`, `cluster_uuid`,
`group_id`, `minimum` and `members`. Version is `1`; minimum entry, snapshot and
session versions are each `1`. Group and member IDs are canonical decimal
strings. Each member supplies `member_id`, `address`, `public_key_sha256` and
`roles` (`voter`, `outgoing`, `learner`, `next`). Include every current member,
not merely a quorum. The pins must not contain a selected cut or data digest.
Optional `auto_leave` defaults to false; true is rejected because an automatic
configuration transition is not a stable offline baseline. Quiesce that
transition first rather than changing the pinned evidence to hide it.

Each node also needs its existing peer identity configuration: `cluster_uuid`,
numeric `local_member`, `members` (numeric IDs, address, SPKI pin and numeric
`groups`), and absolute `ca_file`, `cert_file`, `key_file` paths. Certificates
must validate for server and client use and match their independently pinned
local identity. Never distribute private keys with collected artifacts.

On every member, using its actual group data directory:

```sh
./elastickv bootstrap probe --pinned-config /ops/pins.json \
  --peer-config /ops/group-1.json --raft-data-dir /data/group-1 \
  --operation-id "$OP" --member-id 1 --output /ops/member-1.probe
```

The command obtains native offline ownership, measures retained data and actual
committed native state, then signs only that local observation. Standard output
is a measured expected-config proposal. Independently compare and review the
proposals from all members; retain the agreed proposal as `/ops/expected.json`.
Any different cut, role, data digest or watermark requires investigation before
migration. Do not edit evidence or normalize a differing cut.

Redis key index candidates are rebuilt from local data and can differ between
members at the same applied cut. The probe validates their format and
authenticates encrypted rows, then excludes these candidates from the agreed
data digest and MVCC version count. All retained authoritative MVCC rows and
raw metadata still participate. Preparation and resume still compare physical
rows against each member's original image, including its candidates.

Collect the public signed probes and assemble one manifest:

```sh
./elastickv bootstrap manifest --expected-config /ops/expected.json \
  --operation-id "$OP" --probe /ops/member-1.probe \
  --probe /ops/member-2.probe --probe /ops/member-3.probe \
  --output /ops/baseline.manifest
```

## Prepare And Certify

Run `inspect`, then `prepare`, then `resume` on every member, with the same
manifest, expected configuration, operation ID and that member's original ID:

```sh
./elastickv bootstrap inspect --expected-config /ops/expected.json \
  --manifest /ops/baseline.manifest --raft-data-dir /data/group-1 \
  --operation-id "$OP" --member-id 1
```

Replace `inspect` with `prepare` and then `resume`. Preparation retains a
verified source backup and journal. Resume completes the exact prepared
transformation; a successful bound migration is not yet policy activation.
Retain the journal and backups when any command reports an ambiguous failure.

While **all nodes remain stopped**, attest each bound local state:

```sh
./elastickv bootstrap attest --expected-config /ops/expected.json \
  --manifest /ops/baseline.manifest --raft-data-dir /data/group-1 \
  --operation-id "$OP" --member-id 1 --peer-config /ops/group-1.json
```

Retain each public JSON acknowledgment and collect all of them. The attest
command verifies the bound WAL, marker, intent, original backup and exact store
transformation before signing. Original probes are not readiness acknowledgments.

```sh
./elastickv bootstrap certify --expected-config /ops/expected.json \
  --manifest /ops/baseline.manifest --operation-id "$OP" \
  --ack /ops/member-1.ack --ack /ops/member-2.ack --ack /ops/member-3.ack \
  --output /ops/activation.bin
```

Repeat independently for every group, including dedicated TSO group zero when
present. Only then configure each group's `activation_file` with that group's
complete activation artifact and `startup_token_file` with a shared startup-only
credential distinct from admin, migration and S3 credentials.
Keep the independently supplied activation artifact configured across restarts.
A received snapshot can carry another member's original baseline probe. Such
a probe is only source evidence: runtime must match it to the complete configured
manifest and separately verify this receiver's own version-2 WAL identity and
preparation digest. A snapshot never establishes local preparation by itself.

## Start And Verify

For protected MVCC learner additions, configure `learner_controller_token_file`
on every replica eligible to lead the group if additions should remain available
after failover. Apply the same setting to the protected groups sharing a listener.
Issue the credential to membership operators separately from startup, Admin,
migration, and S3 peer credentials. Send `RaftAdmin.AddLearner` to the current
group leader over mTLS with the `x-elastickv-learner-controller-token` gRPC metadata.
With no configured controller token, protected additions return `PermissionDenied`.

Start all members with their original identities and the protected per-group
configuration directory, using `--raftBootstrapPeerConfigDir=/ops/protected`.
That directory contains `group-N.json` for every local group, including group
zero when dedicated TSO is present. Identity/session traffic must be available before
catalog readiness; public data remains closed until every local group reaches
DataReady. Never treat an activation RPC timeout as proof of either abort or
success: inspect independently recovered durable policy and applied progress.

An initial catalog read may lose its generation ticket to native recovery or
writer registration, or be overtaken by a newer watcher snapshot. Startup
discards that stale observation rather than
marking it loaded or failing the process. The readiness reconciler reloads it
under a fresh ticket before DataReady; corruption, closed/fatal admission and
shutdown are still errors. No unguarded catalog initialization is attempted.

Verify the same activated policy on all replicas, catalog routes, ordinary
leader and follower read/write paths, dedicated TSO when used, and a controlled
restart without losing data or policy. Keep backups and migration artifacts
until these checks and the latest-HEAD review/CI gates have completed.

## Protected Wire Transactions

`MULTI` acquires one receiver-local owner. Queued commands copy their arguments
and retain that owner through `EXEC` or `DISCARD`; neither queued commands nor
EXEC obtain replacement authority. A nested MULTI returns its protocol error
without replacing the original queue. Unsupported commands and queue-time arity
failures poison EXEC with `EXECABORT`; ordinary execution errors retain their
per-element result semantics. A queue is bounded by 65,536 commands and a 64 MiB
accounting budget including copies/overhead. All protected transaction queues
also share a server-wide 64 MiB budget, reserved before cloning commands and
retained until execution and owned children finish. Resource overflow discards
the transaction and closes its connection; buffered commands cannot become new
standalone writes. Idle queued transactions expire after 30 seconds by default.
These bounds cover retained protected queue copies, not all parser buffers,
execution allocations or legacy-mode queues.

Protected RESP replies have a separate receiver-wide 128 MiB backing-capacity
budget, independent of client IP and transaction ownership. Capacity is reserved
before allocation, including old and new buffers during growth; one reply is
still limited to 64 MiB. Protected network publication avoids redcon's copying
pipeline writer, retains capacity until synchronous output completes, and uses
a bounded write deadline. Detached messages release their capacity after each
flush. Exhaustion rejects output or closes the connection; a write whose effects
may already have committed keeps its unknown-outcome semantics. These are reply
capacity bounds, not bounds on backend/parser working sets or eventual GC/RSS.

Ordinary protected commands also share four execution slots acquired before backend
reads or proxy forwarding, so concurrent GETs cannot each materialize a large
value before RESP admission. A slot remains held through synchronous command
work, owned-child joins and output. An idle MULTI retains no execution slot;
EXEC acquires one before running queued work. When all four slots are occupied,
up to four ordinary commands can wait in FIFO order for up to 250 ms before
dispatch. This does not copy command payloads or renew transaction ownership.
The idle-wait lane does not queue. Queue overflow or timeout returns BUSY and closes
the connection, draining parsed commands and cancelling any retained transaction.
This is a deliberate concurrency bound, not an unchanged-throughput claim or a
bound on every individual command's internal allocations. Legacy mode is not
subject to this protected-mode gate. The idle-wait commands XREAD and BZPOPMIN
use a separate bounded four-slot lane, so sleeping consumers cannot exclude
ordinary XADD/ZADD or Lua producers. EXEC uses the ordinary lane. Each lane
retains the original operation owner;
no authority is refreshed while waiting or executing.

Revocation discards the queue and closes the old connection. Reconnect only
for a genuinely new request; do not attach old queued work to a new handle.
Disconnect, idle timeout and server Close cancel and join owned children;
context-insensitive work retains ownership until it has actually returned.
Follower EXEC forwarding retains the original receiver owner, uses a dedicated
target connection and does not automatically retry a lost reply. A top-level
unknown-outcome error, including terminal response overflow after a write,
must not be interpreted as an EXEC abort or proof that writes were absent.
Legacy mode retains its existing transaction behavior.

## Protected Startup Rotation

For a separately verified protected deployment with the existing encryption
configuration/key material, `--encryptionRotateOnStartup` requests the local
typed startup recipe. It does not supply admin authority to callers. Keep the
public data gate closed while rotation responsibility or the current installed
encryption projection is unresolved. A completed startup Wait is not permanent
permission: later election, native encryption apply or wrapper publication can
invalidate the generation and require fresh recovery/registration.

An already active storage envelope is mandatory. Startup rejects an inactive
storage envelope synchronously, before workers start; waiting for registration
or identity-only readiness cannot make that profile supported. Preserve the
existing Raft envelope activation, namespace and multigroup restrictions.
Local startup rotation does not enable a previously unsupported combination.
The actual single-data-group active storage and Raft envelope E2E covers local
requested startup rotation, business write/read and protected restart; the final
focused race run passed in 22.119s. Its accepted offline baseline cut remains
plaintext. Encrypted three-member follower permission (F), term-change and
lost-result scenarios remain unvalidated end to end; lifetime unit coverage is
not a substitute. This bounded result does not establish production operation.

The separate encrypted-legacy migration E2E starts with actual encrypted MVCC
history and retained Raft state, executes prepare/resume and activation, then
checks protected business writes and restart. External rotation E2E exercises
the authenticated RPC, exact retry after an unknown outcome, rejected requests
and encrypted business restart. Both remain single-data-group evidence, not
encrypted multi-member fault-injection or production-operation evidence.

Validation uses the actual installed wrapper, active Raft key, nonce identity
and cutover state, checked against durable sidecar/checkpoint/registration
evidence. A sidecar naming a new key does not mean that key is already installed
for writes. Registration can run through the still-installed old wrapper while
the new key is pending; the decoder must not depend on completion of the very
registration it is needed to admit. Authenticated complete inner parsing and
exact recipe grants are required even for encrypted controls. The final
admission seal covers ciphertext; an opaque encrypted prefix is not a bypass.

On a follower, the supervisor must complete the native Recovery ReadIndex and
applied barrier under its original handle, then validate/publish the current
installed projection before local permission can reopen. This recovery-only
path does not relax ordinary read or peer-proposal admission. Lost replies,
leadership changes and cancellation leave an owned rotation outcome unresolved
until independent reconciliation; do not delete state or issue an arbitrary
admin retry to force completion. Fatal mismatches keep admission closed.

Use the explicit offline procedure, not runtime rotation, to migrate encrypted
legacy snapshots/WAL or stores. External rotation captures request authority
before queueing and is serialized with startup rotation. A cancelled or unknown
external outcome is reconciled read-only; the supervisor never reproposes that
command using a new process-owned handle. Retry only the exact request after
checking the durable outcome; an applied index alone is not fresh authority.
Check the exact build/profile against the bounded evidence above before
operational enablement. Composed lint/review remains a separate gate; single-node
rotation/restart and native follower-barrier tests do not substitute for the
unvalidated encrypted multi-member scenarios.
