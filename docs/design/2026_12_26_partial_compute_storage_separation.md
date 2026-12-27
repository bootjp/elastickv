# Run protocol adapters and KV storage on separate hosts

Status: Partial
Author: bootjp
Date: 2026-12-26

## Goal

Scale protocol compute independently of the replicated KV cluster. An
operator can add, drain or replace an adapter without moving a shard,
changing Raft membership or copying a data directory. Existing combined
deployments keep their defaults. This proposal follows the gRPC adapter
independence work and can be reviewed independently of PR #1709.

    clients --> compute hosts A, B --> authenticated KV RPC --> storage nodes
                protocol sessions                            catalog, TSO
                logical keys                                 Raft, MVCC, GC

## Progress

M0 adds the retained-snapshot contract test in
`adapter/grpc_retained_snapshot_test.go`. M1 adds `--storageOnly` and the
startup, maintenance, shutdown and restart tests in
`internal/server/storage_only_test.go`.
[M2](2026_12_27_implemented_redis_compute_adapter.md) landed in #1753. It
introduces `cmd/redis-compute` and a scoped `ComputeRead.Project` endpoint
for Redis GET. The [deployment guide](../redis_compute.md) describes its
namespace, mTLS requirements and limits. [M3 single-key writes](2026_12_27_proposed_redis_compute_writes.md)
cover a subset of M3. The remaining capabilities and M4 are still open.

## Dependencies before M1

- In internal/server/server_runner.go, preparePublicServices binds Redis
  and DynamoDB and startPublicServices requires both listeners. Empty
  addresses can bind ephemeral ports. SQS already supports an admin-only
  object and S3 has a backfill-only path.
- internal/server/public_servers.go passes a local ShardStore, coordinator,
  active timestamp tracker and apply observer to Redis. Its listener setup
  creates the delta compactor. DynamoDB also supplies admin table metadata.
  Removing these constructors wholesale would lose storage responsibilities.
- cmd/redis-proxy speaks Redis to its backends. It still needs a Redis
  listener on a storage host. The new path must work with that port closed.

## Decisions

Compute authenticates protocol clients, applies command semantics and
encodes physical keys with their logical owner. It can use cached placement
to choose an ingress. Storage authenticates the compute identity, enforces
namespace access, validates ownership against its catalog and retains
migration fences and deterministic replay. Today RawGet accepts a physical
key. Keep deriving ownership for existing layouts on storage until a
separately reviewed, versioned binding is durable across writes, snapshots,
migration and replay. A caller-supplied group never grants access.

Use operation-level reads, scans and atomic mutation batches. Keep transport
selection in server wiring. Both local and remote execution must apply the
same admission and consistency rules, including leader-local reads. Compute
has no Raft identity, local MVCC fallback, persistence clock or peer/admin
credentials. Use a dedicated authenticated data endpoint with an explicit
RPC allowlist and scoped credentials before enabling remote traffic.
Never expose Internal, RaftAdmin, bootstrap or arbitrary forwarding to it.

Storage owns leader fences, timestamp issuance, OCC, transaction recovery,
locks, TTL evaluation and GC. For multi-request snapshots, storage must
pin the read timestamp across participating shards before serving the
first page. Bind an opaque, expiring handle to the principal and snapshot.
Release on completion, bound renewal and reclaim abandoned pins. Reject
expired or compacted reads without silently advancing the snapshot.

Bound deadlines, in-flight bytes and retry counts. Retry safe reads on
route changes within the original snapshot. Reject a stale write before
admission or return an unknown outcome after an ambiguous dispatch.
Never replay an ambiguous mutation without durable deduplication and
outcome lookup. RawPut.operation_id alone does not provide that guarantee.
Keep connection state on compute. Drain or disconnect sessions on restart.
Require a separate delivery design for Pub/Sub and blocking wakeups.

## Milestones and acceptance

0. Pin existing RawKV point reads over independent gRPC connections for
   binary data, empty values, absence, TTL and tombstones. This baseline
   covers retained versions only. It does not establish snapshot leases.
1. Add an explicit storage-only startup option. Validate conflicting public
   addresses and advertised protocol maps before binding. Keep maintenance,
   internal RPCs, admission and admin metadata available. Verify actual
   bound ports, startup failures, shutdown and restart in subprocess tests.
   Combined mode must pass the same regression suite unchanged.
2. Pilot one read-only adapter command on a separate host. Start with
   Redis GET for strings only after proving type, expiry and missing-key
   semantics at one storage snapshot. Reject unsupported commands and
   incompatible peers explicitly. Compare responses against combined mode
   and test denied namespaces, network loss, adapter replacement, leader
   transfer and split cutover with all storage protocol ports closed.
3. Gate scans, writes, transactions and event delivery independently.
   Verify cursor parity, pin reclamation, unknown commit outcomes, and
   crash recovery before enabling each capability. Run Jepsen with compute
   and storage failures injected separately. Compare throughput, p99,
   request counts and bytes per command against combined mode.
4. Move each remaining protocol after its own parity and failure tests.
   Keep blob durability and background maintenance on storage. Revisit
   persistent owner bindings separately to retire legacy layout decoders.

Roll out by draining a small pool of combined listeners into remote
compute per supported workload. Keep a compatible combined pool for
rollback. Drain remote sessions before switching traffic back, resolve
outstanding writes on storage and allow abandoned pins to expire. The
first two milestones require no persisted format or membership change.

## M1 startup contract

The production server accepts an opt-in `--storageOnly` boolean. It
suppresses the implicit Redis and DynamoDB addresses. Reject nonempty
explicit Redis, DynamoDB, S3 and SQS addresses (including explicit
defaults), `--sqsPublicEndpoint`, all four protocol proxy maps and
`--filesystemMount` before opening a store or a socket. Empty address
flags are allowed. The SQS FIFO partition map still determines storage
ownership. Do not synthesize local protocol targets from Raft addresses.
Changing the role requires a restart. Use a KV-only workload for this
stage. In a mixed cluster a combined node cannot forward a wire command
to a storage-only leader. Mixed protocol traffic is outside this stage.

Keep the existing Raft and KV gRPC listener, transport policy, readiness
and startup fences. Health, metrics, profiling and admin endpoints follow
their own flags and access rules. This switch neither isolates KV from
peer RPCs nor grants remote adapters access to the node port.

Keep delta compaction and its legacy metadata reports independent of
Redis serving. Supply protected request admission when constructing the
compactor so no pass can bypass ownership. Skip the Redis command server,
Lua pool and serving-only key index builder. Keep the storage write
projection unchanged. Keep the DynamoDB admin source and drain its workers
on shutdown without calling HTTP Serve. Reuse the existing queue reaper
and peer-only S3 blob maintenance paths with their usual prerequisites.
No changes to persisted data, timestamps, routes or protocol messages.

Test conflicting flags, suppressed defaults, absence of bind attempts,
maintenance admission and shutdown. Exercise production startup in a
subprocess with a real KV write and read, SIGTERM, restart using the same
data directory and read after restart. Exercise combined mode separately.
Verify open sockets on a running binary and run the full Jepsen matrix
for compatibility. Roll back by removing the flag and restoring the
combined listener configuration after draining KV traffic.
