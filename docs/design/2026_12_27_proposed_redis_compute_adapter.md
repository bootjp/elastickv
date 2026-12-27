# Run Redis GET on an independent compute host

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Goal

Deliver M2 of [compute and storage separation](2026_12_26_partial_compute_storage_separation.md).
Move one Redis read path to a replaceable process. A storage-only cluster
can serve this process with every public protocol listener closed. The
pilot targets a reserved namespace of a Redis deployment. On-disk keys,
peer message schemas, ordinary unbudgeted reads, membership and timestamp
issuance stay unchanged. Combined mode gains a route check on timed
mutations as described below.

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
with the active timestamp tracker. Use the timed read path for the same
applied MVCC cut and data leader expiry sample used by Lua.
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

### Skip an expired legacy value

The layout policy in the adapter may omit the bare value after a prefixed
miss when the validated TTL point expires at or before the sampled leader
instant. Return the normal empty result for this skipped probe. Keep the
TTL in the response so compute independently applies the same expiration
rule. Never use the compute host clock. An absent or malformed index
cannot justify omission. A prefixed string still takes precedence.

Continue the remaining type probes. A collection can have a live inline
expiry even when a stale secondary index exists. As in normal Redis
operation, assume a single logical type per key. Repairing simultaneous
string and collection encodings is outside this pilot. Do not synthesize a
value, read the expired bytes for a presence proof or change the grant,
wire layout, storage budget or final validation. Test a bare string larger
than the budget at, before and after expiry, and inline precedence.

### Carry the timed read route into single-group writes

Keeping single-group positions for compute also gives timed Lua mutations
a catalog version. Check it immediately before dispatch and carry its
existing wire encoding on the operation copy. Reject a conflicting caller
version or a changed catalog before calling the coordinator. A transition
from version zero is checked locally even while zero remains unpinned on
the wire for older peers. Preserve the original timestamp, including the
initial cut of one for an empty group. No additional barrier, clock sample
or strict single-group index check is required for a script. Leave
unsharded dispatch and multi-group OCC floor selection unchanged. Exercise
both unchanged and advanced catalogs, including a single-group route that
retains its group ID.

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

### Separate handshake capacity from authenticated sessions

Keep the authenticated limits at 64 Redis sessions and 32 storage data
sessions. Each listener has a separate pool of at most 16 pending mTLS
handshakes, with at most four per source IPv4 address or IPv6 /64. Use
the TCP peer address, normalize IPv4-mapped IPv6 addresses and reject
unrecognized sources. A shared NAT or proxy shares that pending limit.
Close excess connections immediately and continue accepting. Bound the
source table by the pending pool and remove entries as counts reach zero.

Only transfer a connection to the session pool after the full TLS
handshake, including verification of the client identity. Keep the
existing five-second handshake deadlines. On storage, wrap the gRPC
transport credentials and preserve TLS authentication information, ALPN
and the same admission policy through credential cloning. On Redis,
transfer before reading any commands. Refuse sessions when full. Close
releases the current slot exactly once, including cancellation and
concurrent close. No connection evicts an existing session.

Test admission, refusal, reuse and shutdown on both transports. This
isolates pending work from authenticated capacity. Networks with many
sources can still exhaust the pending pool. Keep both endpoints private
and apply network admission controls at the deployment boundary.

### Re-sample the clock before issuing a snapshot

An idle three-voter test with two compute clients returned 18 TRYAGAIN
responses in 738 reads of a 1 MiB string. All 18 observed an advance in
Raft index with unchanged last commit timestamps. In 17 cases this occurred
while selecting the initial snapshot, before any data probe. An index can
advance for reasons other than a user write. We cannot assume such a
change is safe to ignore.

Opt in to one additional leader clock sample only for this endpoint.
Collect all group positions P0, sample the clock, then collect P1.
If P0 and P1 match, use the existing path. Otherwise require exactly
the same ordered group IDs and last commit timestamps, with no index
regression and at least one strictly advancing index. Discard the clock
sample. Use P1 as the lower bracket, sample the clock once more, then
collect P2. Require P1 and P2 to match exactly. Reject any further
movement, changed timestamp, changed group set, cancellation or RPC
failure. Keep the initial catalog version and reject changes before
probing and again at the end.

This operation runs within the original admission and deadline, before
issuing a read capability or pin. It never repeats probes or resets the
byte allowance. ValidateAllGroups remains strict, including index-only
advances after the clock sample. No client, command or RPC replay is
added. Existing Lua and other timed readers retain the original single
clock sample. Test both paths and verify that terminal validation still
rejects movement after the snapshot is issued.

### Bound storage reads before allocation

Apply a cumulative 4 MiB materialization budget to each projection in
addition to the encoded reply limit. Storage creates it after validating
the plan. Compute cannot supply or increase it. Share the remaining bytes
across point and presence probes, scan pages, discarded rows, staged
versions and remote leader reads. This can reject a small final reply that
required a large amount of intermediate data. Stop with a limit error,
discard partial results and release the read pin.

Use a generic, opt-in request budget below the adapter. Check stored
lengths before fetching out-of-line values, copying or decrypting them.
Charge scan keys and stored values, including envelope overhead. After
authentication and before decompression reserve any additional expansion
using the decoded length. Preserve authenticated visibility checks. The
budget measures logical read work, excluding engine block caches, allocator
overhead and temporary copies of already bounded data.
Ordinary reads without the budget keep their existing behavior.

The budget includes migration data stored in the control keyspace. Charge
copied V4 rows, projected event pages and metadata read from a pinned
generation before materializing them. Cold verification must complete
within the allowance or return a limit error without caching a partial
verification. A normal, unbudgeted read can warm the cache. A request
running out of bytes must never invalidate a verified generation. Keep
invalidation for actual data or verification failures. Check that both
point and range reads still work after a limited request fails, for cold
and warm generations.

Forward only the remaining allowance with internally routed RawGet,
RawScanAt and per-key RawLatestCommitTS calls. A presence check before
falling back to a legacy route can read a generation row even when the
value is absent. Cap receive size, require the peer to acknowledge usage
and debit that usage before accepting a response or reading the next page.
Use opt-in gRPC metadata so the protobufs and stored records stay unchanged.
Missing or invalid accounting fails the read. Upgrade all storage peers
before enabling the compute listener. An older peer can ignore the request
metadata even though the caller rejects its result.

Test in-memory and Pebble point reads and scans, encrypted compressed
values, cumulative limits, forwarding and mixed versions. Use small test
budgets and verify the original reads still succeed without a budget.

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
