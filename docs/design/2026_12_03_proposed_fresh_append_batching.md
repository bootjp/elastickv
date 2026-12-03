# Read-dependent Fresh1PC in protected follower append batches

Author: bootjp

Status: Proposed for integration. Performance adoption remains open.

## Scheduling change

At `d797ee4b6`, a sharded coordinator could emit a single Fresh1PC PUT that
the leader recognized for its bounded proposal turn. The follower recognized
only standalone CAS commands for its bounded append turn. Four protected
appends at commit 1 carrying actual coordinator output reached the follower
WAL as a first Save of index 2, with indexes 3 through 5 still queued.

The new follower case accepts a plaintext single-request frame of at most
128 KiB, including its opcode. The leader and follower share the existing
strict PUT shape check. It requires a stamped one-phase transaction, exactly
one complete V1 metadata header and one direct user-key PUT, matching primary
key, and a commit timestamp above the start timestamp. The follower additionally
requires a populated observed route version and exactly one read of the
written key. A plain PUT with no read dependency still takes the ordinary path.
The protobuf field allowlists, wire-size check and metadata validation exclude
unknown fields, other mutations, retry or binding metadata, internal namespaces,
and control commands. Batch frames and encrypted entries fall back. The CAS
decoder and its existing size and V2 metadata rules remain independent.

Classification reads the proposal without changing its bytes, read dependencies
or routing proof. The scheduling decision carries no authority. The normal
apply path verifies route ownership and performs OCC for each committed entry.

## Owner and durability boundaries

The synchronous protected follower starts with no pending Ready and an applied
index equal to commit. The queued appends must extend the exact previous index
and term with current-term normal data. Leader, term, commit, configuration and
receipt generation must match throughout the turn. The cursor also pins the
encryption cutover. The owner samples the actual cutover before validating the
persisted suffix, at each extension and when deciding whether to continue.
Even a change that leaves all the indexes in plaintext ends the turn.

The owner inspects at most 64 existing uncommitted entries and 128 KiB of
suffix. A control entry in that suffix prevents grouping. The new turn retains
its separate limits of 32 messages, 64 entries and 128 KiB of encoded messages.
It consumes only already-waiting work. Priority traffic, ticks, local work,
configuration or snapshot transitions, and admission denial still end the turn.
A discovered normal boundary stays ahead of later normal messages in the FIFO.

Each Step requires the individual native check and the actual receipt's
admission scope. One synchronous Ready persists the entries in order. Each
original append gets its own response after successful persistence. A failed
Save suppresses the responses even when WAL reopen finds the entries. A later
commit advances the FSM in log order, retaining each entry's own result and
Pebble durability boundary.

## Regression evidence

The classifier RED used the coordinator's sharded read-dependent frame. The
protected-owner RED used a real session over an in-process gRPC listener, the
production KV FSM classifier, and a gated etcd WAL. The old first Save contained
`[2]` against an expectation of `[2, 3, 4, 5]`.

| Check | Expected observation |
| --- | --- |
| Four prequeued frames | One entry-bearing Save of indexes 2-5, four native checks and four individually indexed responses. The queue contains zero ACKs while Save is held. |
| WAL reopen | Exact original proposal envelopes and payloads at all four indexes after success or injected post-write failure. Pre-write failure leaves zero entries. Both failures produce zero ACKs. |
| Uncommitted suffix | A persisted Fresh1PC at 2 allows the next Save of 3-5. A fence activation at 2 restricts that Save to 3. |
| Changed authority | Revoking the peer receipt before the second Step leaves only index 2 accepted. Changing the cutover within the plaintext range also stops extension. |
| Catch-up after a held Save | Both schedules queue the same four messages while a preceding term-2 HardState Save is blocked at commit 1. After reconciliation and release, the ordinary single-step path needs four subsequent Saves through ACK 5. The batched path needs one. |
| Ordered apply | Separate commit advances to 2, 3, 4 and 5 yield success, write conflict, success and write conflict on the same key. Both schedules return those indexes in order. The visible values are value-0, value-0, value-2 and value-2. Pebble's durable applied indexes are 2, 2, 4 and 4. |

The catch-up comparison counts real entry-bearing Saves. Timeouts in the tests
only detect a stalled fixture. To repeat the focused checks with Go 1.27.4
and the repository's linter configuration, run

```sh
tests='Test(IsAppendBatchPayload|IsProposalTurnPayload|Protected(FreshAppend|AppendBatch|ProposalTurn))'
go test -count=1 -run "$tests" ./kv ./internal/raftengine/etcd
go test -race -count=1 -run "$tests" ./kv ./internal/raftengine/etcd
golangci-lint run ./kv ./internal/raftengine/etcd
```

## Performance evidence still required

The original R10 performance gate failed with 2,309 UNKNOWN outcomes in primary
and 684 in hot. The separate R11 primary diagnostic at 217/s recorded 83
UNKNOWN outcomes. Reported maximum sync times were 19.4/9.5 ms on the leader
and 53.5/36.4 ms on n3. The n2 capture was incomplete. The original VMs and
keys were all deleted, with deletion verified at 13:53 UTC.

The source gap establishes a way to reduce subsequent follower Saves after
work accumulates. The contribution to UNKNOWN outcomes, including those in
the hot cell, remains undetermined. Adoption requires a full original trial
on a fresh lease after integration, with the original calibration, workloads,
deadlines, thresholds and checkers.
