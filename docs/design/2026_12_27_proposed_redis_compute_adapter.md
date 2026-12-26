# Run Redis GET on an independent compute host

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Goal

Deliver M2 of [compute and storage separation](2026_12_26_partial_compute_storage_separation.md).
Move one Redis read path to a replaceable process. A storage-only cluster
can serve this process with every public protocol listener closed. The
pilot targets a reserved namespace of a Redis deployment. Combined mode,
on-disk keys, peer RPCs, membership and timestamp issuance stay unchanged.

    RESP2 client -- mTLS --> redis-compute -- mTLS --> ComputeRead.Project
                                                        storageOnly node
                                                        KV, catalog, Raft

## Implementation

The implementation is under review. This document stays Proposed until the
executable and data endpoint land on `main`, following the
[design document lifecycle](README.md#filename-convention).

Build the standalone process from `cmd/redis-compute`. The optional listener in
`internal/server/compute.go` serves the contract in `proto/compute_read.proto`.
See the [deployment guide](../redis_compute.md) for certificates, limits and
rollback. The parent design tracks the remaining commands and adapters.

## Decisions

### Two separate trust boundaries

Build `./cmd/redis-compute` as a separate executable. It accepts RESP2 bulk
arrays over TLS and authenticates clients by client certificate. Give it a
dedicated client trust root and an allowed client DNS SAN. A different TLS
identity connects to the configured storage data address. Verify the server
name and CA. Compute needs no node credential, storage directory, Raft ID,
local clock for visibility, local replica, cache or administrative connection.

Add a listener only on explicit request to the production server in
`--storageOnly` mode. Require a server certificate, key, dedicated client
CA, exact client DNS SAN and one reserved key prefix. Reject partial
configuration before opening storage. Use TLS 1.3 with verified client
certificates on both hops. Keep compute and peer trust roots separate.
Only the new unary data service is registered. No reflection, RawKV,
arbitrary forwarding, peer, bootstrap, admin, transaction or mutation RPC.
Start serving after the normal startup fences. Stop accepting on shutdown,
cancel work and join the handlers before closing storage.

Reserve one ASCII namespace such as `cache:` (letters, digits, hyphen or
underscore followed by a colon) for this identity. The grant includes the
legacy bare strings in that namespace. Operators must reserve these bytes
exclusively for Redis, including in RawKV. Legacy bare values have no tag
that can prove their origin. An unrestricted or internal prefix is invalid.
Key suffixes and values can contain arbitrary bytes. Reject mismatched
owners, physical keys and probes before storage access, even for a valid
client certificate. Return only sanitized errors to callers.

### One request, one read cut

Compute owns the logical user key, the physical read plan and RESP results.
Introduce a versioned `ComputeRead.Project` protobuf. Send the literal
owner and canonical bounded point and prefix probes, with a primary point,
an auxiliary TTL point and fallback probes on a primary miss. Storage
checks the entire plan against the allowed physical layout for that owner.
The client cannot provide a route, group, end key, timestamp or cursor.
The generic executor returns ordered presence bits, selected raw values
and the leader's expiry instant. A hit on the primary point skips the
fallback. Return presence only for member probes and legacy collection
blobs. Stop on the first list metadata or delta hit. If the overlapping
old list delta prefix is needed, page past unrelated base records under
the same snapshot and deadline. Check the exact key and value shape before
reporting presence. Do not return foreign rows.
Limit metadata deltas and fail closed if a necessary result is truncated.
The policy uses the existing layout codecs. No command parser, type
resolution, Redis error selection or payload decoding runs in the KV path.

Acquire the normal bootstrap request owner and a fresh `kv.ReadRequest`
with the active timestamp tracker. Use `kv.BeginTimedReadTimestamp` for
the same applied MVCC cut and data leader expiry sample used by Lua.
Use the issued capability for every probe through the sharded store.
Keep the request open until reads and validation finish. Validate timed
positions with `ValidateAllGroups` and recheck the catalog version captured
before the clock sample on every path, including a single group. Carry
that version through the probes. A changed route, leadership failure,
compaction, stale ownership or incomplete proof fails the entire read.
Terminal admission and cleanup apply on every path.
There is no cross-request handle. Never assemble a response from two
snapshots or silently substitute an empty result on failure.

Resolve strings on compute with the existing Redis codecs and the returned
instant. Preserve prefixed and bare legacy strings, inline and indexed TTL,
binary data, empty bulk vs null, tombstones and current HLL behavior.
On a miss, distinguish expired or empty collections from live non-strings
using list metadata, legacy layouts, stream metadata, wide-column members
and aggregate lengths including deltas for hashes, sets and sorted sets.
A list uses metadata or delta presence regardless of its stored length.
Live non-strings yield WRONGTYPE.
Share the Redis decision logic with combined mode where practical and
test parity on the same data.

### Limits and deployment

Accept only GET with one key. Refuse other commands explicitly, including
writes, transactions and session setup. Require a RESP2 client that can
use mTLS without negotiation. Bound connections, idle time, bytes per
command, gRPC message sizes, concurrent operations and RPC duration on
both sides. Reject malformed frames, unsupported versions and incomplete
replies. Report temporary failures as TRYAGAIN, without internal topology
or error details. No application retries within a GET. A new command
starts a new read. A gRPC connection may reconnect between commands.
The first version uses one configured storage ingress. The existing
shard layer handles leader changes. The all-group timed fence favors
correctness over throughput and may reject reads under concurrent writes.

## Verification and rollout

1. Check plan authorization, limits, cancellation, terminal ownership,
   pin release, malformed replies, protocol compatibility and TLS identity.
2. Compare combined and remote responses including expiry and legacy
   layouts. Exercise real sockets and separate processes. Close all
   storage protocol ports, drop connectivity, replace compute, transfer
   leadership and exercise split cutover. Require a valid result or an
   explicit error during transitions and correct reads after recovery.
3. Run race tests, import guards, lint, the normal Jepsen suites and
   scheduled stress. These suites check combined-mode regressions. Record
   separate evidence for the new path. Include a cost benchmark.

Run the focused checks from the repository root. The split test starts
three nodes and waits for the migration to complete.

```sh
go test -race -count=1 ./cmd/redis-compute ./internal ./internal/server ./adapter ./kv \
  -run '^Test(Compute|RedisCompute|RESPFrame|StorageOnlyCompute|TimedSnapshot)'
go test ./adapter -run '^$' -bench '^BenchmarkRedisComputeGETCodec$' -benchmem
```

Roll out to a reserved read-only workload. Drain clients and stop compute
to roll back. Remove the optional listener settings on storage restart.
Restore combined listeners if needed. There is no data migration.
Scans exposed to clients, writes, Pub/Sub, other protocol adapters and
general-purpose snapshot leases remain separate milestones.
