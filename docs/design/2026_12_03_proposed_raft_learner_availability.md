# Maintain client API availability during Raft learner admission

Status: Proposed
Author: bootjp
Date: 2026-12-03

## Background and goal

When a temporary learner was added to production ElasticKV for data migration, the existing voters synchronously generated FSM snapshots of about 21 GiB each. Several voters lost readiness at the same time. Redis, DynamoDB, S3, and SQS requests failed during the outage.

Learner admission and initial synchronization must allow client reads and writes to continue while the existing voters have a quorum and the client paths are healthy. Promotion and removal use the same membership apply path. Implementation and validation are scoped to an isolated environment. Production deployment, membership changes, and storage configuration changes are outside this scope.

## Where membership apply stalls

The reproduction added an empty learner to three voters using the Raft membership API. It traced the configuration commit, apply on each voter, snapshot generation and persistence, transfer, restore on the learner, and voter readiness under concurrent API traffic.

In the original path, each voter serialized and persisted the full FSM snapshot while applying the committed configuration. That blocked further Raft events and client operations on the voter. The readiness probe first reported `membership_changing` and later reported `observation_stale` when the Raft observation stopped updating. Promotion and removal exercised the same persistence path.

## Configuration durability and snapshot consistency

Applying a configuration change synchronizes the WAL containing the committed entry, records the configuration in the FSM, and persists the peer inventory before publishing the applied configuration. On restart, Raft restores the last durable snapshot and replays subsequent committed configuration entries from the WAL. If the peer inventory records a later configuration than the snapshot, recovery preserves the recorded roles while replaying that suffix.

Membership apply can finish while the full snapshot is pending. The snapshot captures FSM data and the configuration at the same applied index. Its term comes from the log at that index. Raft persists the snapshot before compacting and releasing the corresponding log prefix.

## Initial synchronization and promotion

When Raft requests a snapshot transfer, the leader reuses a durable snapshot that covers the recipient's current membership. A peer reusing a removed ID needs a snapshot at or after its latest admission. If Raft has no suitable snapshot, the leader captures the current applied FSM prefix and serializes and persists it on the snapshot worker.

Each group allows one generation job, one outbound stream, and one inbound stream at a time. Catch-up snapshot writes and outbound reads are each paced at 128 MiB/s. A failed transfer retries the published snapshot after a delay. Leadership loss cancels the old leader's outbound transfer. The new leader then determines whether it can reuse a snapshot or must generate one.

Voter readiness follows applied membership, local apply progress, and leader contact during catch-up. Promotion requires the leader's replication match and the learner's reported FSM applied index to reach both the current configuration index and the requested minimum applied index. The leader checks its term and configuration again before proposing promotion.

## Compatibility and rolling upgrades

The design preserves the FSM payload, Raft snapshot metadata, WAL, and peer inventory formats. In the mixed-version test, updated voters restarted from state initialized by the old binary, then synchronized an empty learner running the old binary. Finish updating existing voters before a large learner join because an older voter still generates a full snapshot during membership apply. Before rolling back a voter, verify that its durable local snapshot covers its latest configuration index. See [Raft Learner operations](../raft_learner_operations.md#snapshot-scheduling-and-rolling-updates).

## Acceptance criteria and isolated test results

- Keep Redis, DynamoDB, S3, and SQS reads and writes running on three voters while adding an empty learner and completing initial synchronization. At about 21 GiB, the original run reproduced a roughly 174-second readiness loss on all three voters. In the updated run, all 48,826 voter readiness observations were Ready. Initial FSM apply on the learner took 12 minutes 46 seconds before the change and 14 minutes 59 seconds after it. With Redis traffic still running, the learner then applied index `20258`, past the observed committed cut `20208`.
- Preserve existing API availability when the receiver is slow, disconnects, or restarts, and bound snapshot work across retries. In the 768 MiB run, the receiver was stopped for about two seconds and early promotion was rejected. After the receiver was killed and restarted, the leader reused its published snapshot.
- Verify recovery when leadership changes during synchronization and a voter restarts immediately after applying a configuration. In the 768 MiB run, the learner resumed under the new leader and reached the observed committed cut. The restarted voter recovered the same configuration and an acknowledged Redis write.
- Exercise promotion and removal in automated tests and through real membership changes. In the 128 MiB comparison, the original path generated four full snapshots on promotion and three on removal. The updated path generated no new snapshots for either operation.

### 21 GiB API measurements

The comparison window starts when AddLearner is submitted and ends when the learner reports its initial FSM apply. p95 and p99 include failed requests.

| API | Failures / attempts, before → after | Longest failure streak, before → after | p95 / p99, before → after |
|---|---:|---:|---:|
| Redis | 349 / 3,996 → 15 / 6,014 | 174.31 s → 0.81 s | 751 / 753 → 289 / 528 ms |
| DynamoDB | 387 / 2,576 → 136 / 3,600 | 182.47 s → 0.97 s | 752 / 753 → 566 / 752 ms |
| S3 | 405 / 2,575 → 143 / 3,600 | 172.91 s → 0.93 s | 752 / 754 → 530 / 752 ms |
| SQS | 394 / 4,195 → 118 / 6,319 | 173.67 s → 0.80 s | 751 / 753 → 230 / 518 ms |

The original path generated three roughly 21 GiB snapshots in about 174 seconds per voter. The updated path generated one on the leader in about 196 seconds. Transfer took about 140 seconds before the change and 186 seconds after it. Both runs used the same synthetic fixture and a 24 GiB receive limit set on the isolated processes. A separate run hit the default 16 GiB receive limit and rejected the transfer. SQS write conflicts also occurred in a control run without a learner.
