# Run protocol adapters and KV storage on separate hosts

Status: Proposed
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

## Current dependencies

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
