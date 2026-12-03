# Read-dependent Fresh1PC in protected follower append batches

Status: Proposed
Author: bootjp
Date: 2026-12-03

Implementation is under review. Performance adoption remains open.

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

Classification validates the decoded shape and encoded size without changing
the original bytes, read dependencies or routing proof. Valid protobuf field
order permutations are allowed; byte-for-byte canonical ordering is not a
condition for data-only scheduling. Unknown fields, duplicate/default encodings
that fail the size check, and unsupported request shapes still fall back.
The scheduling decision carries no authority. The normal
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

| Check | Observed result |
| --- | --- |
| Four prequeued frames | One entry-bearing Save of indexes 2-5, four native checks and four individually indexed responses. The queue contains zero ACKs while Save is held. |
| WAL reopen | Exact original proposal envelopes and payloads at all four indexes after success or injected post-write failure. Pre-write failure leaves zero entries. Both failures produce zero ACKs. |
| Uncommitted suffix | A persisted Fresh1PC at 2 allows the next Save of 3-5. A fence activation at 2 restricts that Save to 3. |
| Changed authority | Revoking the peer receipt before the second Step leaves only index 2 accepted. Changing the cutover within the plaintext range also stops extension. |
| Catch-up after a held entry Save | Four frames queued while the WAL held the independent-key Fresh prefix at index 2. After ACK 2, single stepping took four Saves, [3], [4], [5], [6]. Batching took one Save, [3, 4, 5, 6]. Both produced individual ACKs 3 through 6. Term 1, leader 2, configuration index 1 and session generation 1 held throughout the appends. The revocation callback ran zero times. |
| Term change | The original comparison disabled revocation and manually reopened native admission. Its old peer returned gRPC OK during the term-2 HardState Save, invalidating that comparison. In the separate revocation test, the callback calls `Owner.SuspendGroup`. The original heartbeat receipt returned PermissionDenied while the Save was held and again after release. Both old-client probes failed. |
| Ordered apply | The prefix committed at index 2. In both schedules, proposal IDs 801, 800, 799 and 798 returned commit indexes 3, 4, 5 and 6. The results were success, write conflict, success and write conflict. The visible values were value-0, value-0, value-2 and value-2. Pebble's durable applied indexes were 3, 3, 5 and 5. |
| Reordered Fresh fields | A permutation of outer protobuf fields retained mutation order and decoded to an equal request. The classifier accepted the frame and preserved its original bytes. |

The catch-up comparison counts entry-bearing Saves after ACK 2. Timeouts in
the tests detect a stalled fixture. With Go 1.27.4, all 17 selected KV tests
and 36 selected etcd engine tests passed in both the normal and race runs,
with zero skips, including the suffix-boundary table. Full-repository lint
reported zero issues. To repeat
the focused checks with the repository's linter configuration, run

```sh
tests='Test(IsAppendBatchPayload|IsProposalTurnPayload|Protected(FreshAppend|AppendBatch|ProposalTurn))'
go test -count=1 -run "$tests" ./kv ./internal/raftengine/etcd
go test -race -count=1 -run "$tests" ./kv ./internal/raftengine/etcd
golangci-lint run ./kv ./internal/raftengine/etcd
go test ./kv -run '^$' -bench '^BenchmarkIsAppendBatchPayload$' -benchmem -benchtime=200ms -count=5
```

The five-run classifier microbenchmark on an Apple M1 Max with Go 1.27.4
produced the following medians. These measurements were collected on a busy
development host, not the dedicated three-voter performance cluster. The value
size is 1 KiB unless the row names the complete 128 KiB frame. The measured
time is classification cost, not an end-to-end latency or paired p99 ratio.

| Frame | Median ns/op | Range ns/op | B/op | Allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Fresh, 1 KiB value | 1495 | 1489-2311 | 2064 | 28 |
| Fresh, 128 KiB frame | 15278 | 15176-15442 | 132112 | 28 |
| Existing CAS, 1 KiB value | 721.4 | 709.5-729.3 | 1632 | 14 |
| Plain PUT fallback | 1382 | 1372-1394 | 1984 | 25 |
| Control fallback | 2.911 | 2.908-2.953 | 0 | 0 |
| Truncated fallback | 1196 | 1192-1666 | 1888 | 14 |

## Follow-up validation design

Keep the real admission-change callback wired to suspend the peer session.
For the catch-up comparison, hold an entry-bearing WAL Save in the same term,
leader, configuration and session generation. Use a separate-key Fresh prefix
entry, then queue the four original read-dependent entries while that Save is
held. After release, consume the prefix ACK and compare the subsequent Saves
through the last queued ACK. The old session must remain live because no
authority transition occurred, not because revocation was replaced or undone.

Retain a separate term-changing Save test with that callback wired normally.
It must reject the old peer session while persistence is held and after release;
it must not reopen that session merely to make the workload proceed. Keep
proposal IDs distinct from log indexes through transport, WAL reopen, pending
result correlation and ordered apply assertions.

Add explicit empty/reversed/maximum-index suffix boundary cases. Measure the
classifier's CPU and allocation cost for eligible small and maximum-size Fresh
frames, existing CAS, plain PUT fallback and control frames. These microbenchmarks
do not replace the original primary/hot adoption gate. Test a valid reordered
protobuf body and assert both decoded equivalence and unchanged original bytes.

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
