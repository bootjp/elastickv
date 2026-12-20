# Rolling out MVCC version CAS

`--versionCAS` defaults to false. It enables CAS admission on the node that receives a public request and on the group leader that submits it. Roll it out as follows.

1. Deploy CAS-capable binaries to every voter and learner and enable protected Raft bootstrap and its pinned peer TLS. Use the protected [Raft bootstrap procedure](../raft_bootstrap_enablement.md) for its fixed membership. Protected native admission rejects voter and learner additions and promotions.
2. Drain transactions prepared before fence activation and start the nodes with `--commitTSFence`. Wait for the public services to become ready. The fence activation is a replicated entry. Public startup with this flag waits for every local data group to apply it.
3. Start the participating nodes with both `--commitTSFence` and `--versionCAS`. Wait for activation before exercising Get with the version requested and a CAS against its returned token. Check both direct leader and follower ingress. A committed rejection stops the activation worker on that node until restart. Check eligibility before restarting.

Use a fresh protected cluster with one full-range data group. The leader checks the applied fence and queries every other voter and learner through its protected peer session for `RaftAdmin.Status.supports_fixed_group_cas` at the same term and configuration index. Every member must run a binary that supports the session-bound Status probe. An upgraded leader rejects activation and CAS admission while any member lacks the probe. Drain CAS ingress before a mixed-version rollout and resume it after all members have upgraded. The Raft owner rechecks the term, configuration and probe sessions before append.

Starting a leader with `--versionCAS` commits a permanent fixed-ownership marker once the commit timestamp fence and protected membership are ready, even without client traffic. It requires an initial catalog without splits or migration history. Do not enable this on a cluster that needs range splits, membership additions or migration. Versioned reads and CAS cannot initiate activation and are unavailable until the marker applies.

To stop new versioned reads and CAS, stop ingress, drain requests, and restart without `--versionCAS`. Keep the timestamp fence and compatible binaries on all replicas. The marker persists in snapshots and still rejects ownership changes, migration imports, promotion and cleanup. Do not downgrade binaries or manually remove the marker. Migration commands ordered before activation retain their original replay semantics.

A client can reuse a successful response's new version for its next edit. A mismatch means the caller must read again before recomputing an update. `Aborted/CAS_ROUTE_FENCED` certifies that the routed CAS was rejected at apply. An unknown outcome after submission requires reconciliation before retrying a logical update.

## Restore and rollback

CAS tokens belong to one key in one cluster history. Raft snapshot installation and ordinary replay continue that history. An offline point-in-time restore can resurrect a version held by an old client.

Servers refuse `--versionCAS` when a data group carries an external snapshot restore origin marker. Such a replica also reports CAS capability as false with the flag off, which prevents leaders with the flag on from submitting CAS in that group. These checks cover the offline restore tools that persist this marker. Preserve it with the restored data directory.

A manual rewind that copies or replaces data directories can evade origin detection. Before serving a manually rewound cluster, stop all old CAS traffic and restart every node with `--versionCAS` off. Keep it off while old requests can reach the restored cluster. The API does not carry a cluster incarnation. Any future activation after a manual rewind requires fencing all old CAS clients, including pending retries, and requiring fresh version reads from the replacement endpoint before accepting CAS again.

Keep membership fixed after activation. Protected learner additions and membership reservations are rejected. Provision every voter and learner before using version tokens. This restriction is permanent for this implementation, including when admission is switched off.

## Check the public CAS history with Jepsen

On a disposable cluster with CAS enabled, point the client at the public endpoints for three voters. Use a fresh run for each cluster history. From the repository root:

```sh
go build -o /tmp/jepsen-grpc-client ./cmd/jepsen-grpc-client
cd jepsen
lein run -m elastickv.grpc-workload --local --host 127.0.0.1 \
  --grpc-ports 50051,50052,50053 --grpc-tls-ca-file /path/to/cluster-ca.pem \
  --grpc-client-bin /tmp/jepsen-grpc-client --grpc-api version-cas \
  --concurrency 6 --time-limit 30 --rate 36
```

The workload initializes one fresh non-expiring key, records versioned reads, and submits both current and previously consumed tokens. The history checker requires a successful CAS using the highest CAS version already acknowledged at invocation, a read after an update, and a confirmed rejection when reusing a consumed token. Insufficient coverage yields `:unknown`. A read that overlaps a successful update can legitimately return the preceding version. A read started after the acknowledgement must observe that version or a later one. Transport errors remain indeterminate. A run can pass with indeterminate operations when the observed history meets all three coverage conditions and contains no detected violations.

Multiple public endpoints can forward to the same leader. A green client history therefore covers only the states those clients observed. The [indexed FSM regressions](../../kv/version_cas_review_regression_test.go) compare independently applied durable states and exercise one-row cleanup and reopen. The [formal model](../../tla/cas/README.md) checks both failure modes under its stated assumptions.
