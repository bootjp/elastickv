# Write Redis strings from an independent compute host

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Goal

Deliver the single-key write part of M3 in
[compute and storage separation](2026_12_26_partial_compute_storage_separation.md).
A replaceable compute host should accept a Redis write, perform its
protocol decisions and obtain one atomic outcome from storage. Compare
with the default combined server over the wire and across restarts in
both deployment directions. Keep [M2](2026_12_27_implemented_redis_compute_adapter.md)
and its read-only defaults usable without this capability.

    RESP2 client -- mTLS --> redis-compute -- mTLS --> storage-only ingress
                             parse, compute             admit, pin, route
                             RESP answer                one Raft group

## Decisions

### Opt in at both ends

Only register the new ComputeWrite service when the operator sets
`--computeRedisWrites` on a fully configured storage-only compute listener.
This explicitly grants write access to its configured mTLS identity and
reserved prefix, including legacy bare strings. Use a distinct writer
identity and client trust domain for this deployment. Do not share it with
a read-only pool. Limit write ingress to that pool. Require `--enableWrites`
on redis-compute to expose the new commands to its authenticated clients.
The storage grant enforces authority even for a custom gRPC caller.
Default compute keeps its original frame limits and command set. An older
storage endpoint rejects the new RPC before any mutation. Upgrade every
storage peer before enabling writers. Keep public protocol listeners
closed on storage. Never expose a KV, admin or arbitrary forwarding client
to compute.

Support one key in the reserved prefix for SET with the combined parser's
NX, XX, GET, EX and PX options, SETNX, SETEX, DEL, GETDEL and INCR.
Keep GET on the existing unary RPC. Reject unsupported options and
multi-key requests without writing. Transactions, arbitrary mutations,
collection commands, scans, subscriptions and session setup stay out of
scope. DEL and SET can still remove old collection representations.
Support binary keys and values, including empty strings. Keep the 4 KiB
key limit and 16 arguments. Permit at most 64 KiB of new string data in a
write, with 128 additional bytes for command and options. The existing
128 KiB gRPC request and 4 MiB response limits still apply per message.
Charge cumulative storage reads to a single 4 MiB budget through all
probes and cleanup, including reads forwarded to other nodes.

### One ephemeral snapshot per operation

Use one bidirectional gRPC stream as the scoped handle. An unauthenticated
caller cannot open it, and no token is reusable across streams, principals
or restarts. Require a transport deadline of at most five seconds plus
wire rounding. Reject missing or longer deadlines before receiving data.
Cap concurrent write handlers at 16 on the ingress. Bound peer stalls in
both Send and Recv with the transport deadline. Keep the startup gate,
request owner and read pin through the decision. Release the pin and join
admission work on every exit, including cancellation and server shutdown.

1. Compute sends a canonical versioned physical read plan for one owner.
   Verify the entire plan and grant before accessing storage. Use the M2
   projection with the HLL record available for its inline expiry. Use the
   same leader-time bracket, catalog version and read request as GET.
   Storage validates the snapshot before sending the projection. No
   client can supply a timestamp, group, route, read set or commit index.
2. Compute uses that leader instant for expiration, relative deadlines
   and TTL preservation. Compute determines existence, old value, type,
   command preconditions and the precise RESP result. Follow the default
   combined path, including conditional nulls, expired keys, WRONGTYPE,
   HLL handling, integer syntax and overflow. Encode the canonical
   replacement string and its TTL index together. Send one decision and
   half-close. Decisions are keep, erase or replace. A keep covers both
   conditional misses and command errors with no write.
3. Enforce exactly one decision and EOF before dispatch. Validate the
   canonical envelope and matching index bytes. Storage derives every
   target from the original authorized owner. The decision supplies no
   extra keys. Preserve the bytes used by combined mode. Verify the
   route and the timed snapshot again. A keep never dispatches. Finish
   ownership and recheck readiness before issuing the final receipt.
   Compute verifies the receipt and terminal stream status before
   publishing success. Serialize requests on a client connection.

### Expiry during an operation

Use the default data leader's lease time for TTL semantics, separately
from the owning group's commit timestamp. Compute carries the earliest
applicable positive deadline in its decision. Include the old deadline
when the successful operation depends on the live value (XX, GET,
INCR, DEL and GETDEL), and the new deadline for expiring replacements.
Resample leader time after receiving the decision and doing cleanup,
before dispatch. Reject time regression or reaching the deadline with
a definite noncommit. Keep replies can linearize at the initial cut.
There is no automatic second attempt.

The sample alone cannot protect the interval until Raft apply. Never
extend or remove a live old expiry if success or the returned old value
depends on that key being live. Specifically SET XX or SET GET in this
case returns an explicit unsupported-operation error with no write.
Otherwise a GET could observe absence after the old expiry, followed by
a delayed successful conditional write that resurrects the key. A
conditional replacement expiring no later than the old value, INCR
retaining the deadline, and deletion leave no live value past that
deadline. Unconditional SET may change or remove the TTL because its
success and reply are independent of the old value. An expired key is
absent, so SET NX can recreate it. Verify by pausing between stream
messages across an expiry and checking the stored result from another
client. Report these compatibility limits in the deployment guide.

### Atomic physical changes

Only the adapter layout policy understands which keys form an owner.
The KV layer receives ordinary point puts, deletes and OCC read keys.
Replace or erase the prefixed string and TTL index atomically. Clear
legacy bare and HLL anchors, including expired values. Include the full
point read set and write the four collection fences so concurrent creates,
type changes, deletes and collection operations conflict at apply.
Clean up collection metadata, items, membership rows, scores, deltas,
claims and stream entries at the pinned snapshot when the projection
indicates collection storage. Include expired records. Use bounded
fenced scans, check list item ownership and filter overlapping legacy
list delta keys by decoded owner and value. Avoid range deletes. Abort
before dispatch on a malformed layout, read budget exhaustion, or more
than 1,024 collection rows or 512 KiB of cleanup keys. Never truncate.

Use a timed one-phase dispatch with the original OCC cut and observed
catalog version. Require one participant for the entire operation. Check the actual
point read routes, including any legacy fallback, and the full range
expansion for the probes and cleanup scans, including empty results.
Use ShardStore's versioned point candidates and ReadFenceTargetsForRange.
Check the original catalog version before and after route expansion.
Reject ambiguous, unresolvable,
partitioned or cross-group access before dispatch, even if the final
mutation keys would all route to one group. Use the selected group's
sampled watermark (one for an empty group). Check the actual grouped
mutation and read set again at dispatch.

Use ObservedRouteVersionZero explicitly for the one-phase path at
catalog version zero. The normal encoder maps it to unpinned zero.
Require the existing configuration-specific attempt-format activation
gate for this sentinel. Emit no retry attempt ID, so a configuration
change cannot select the attempt-ID fallback that clears the sentinel.
If inactive, fail closed. The ordinary encoder and other callers retain
their current behavior.
The owning group's verified leader stamps the commit using the existing
leader-issued path. An ingress may be a follower. Never fall through to
a locally timestamped or multi-group transaction. Leave the existing
combined dispatch path unchanged. No new persisted metadata, deduplication
record or peer RPC is introduced.

### Outcome contract

Issue at most one mutation decision and one coordinator dispatch.
No automatic retries, no new snapshot on conflict, and no replay after
an ambiguous send. A client may start a new operation after an explicit
noncommit. Before sending a mutating decision, route or availability
failure is safe to report as TRYAGAIN. Preserve explicit authorization,
unsupported endpoint and limit errors. A storage receipt can report a
definite pre-dispatch rejection or a certified one-phase conflict.
After sending a mutation, any unproven outcome, including cancellation,
leadership loss, lost admission, incomplete final status or a missing or
malformed receipt, is UNKNOWN. Close the client session after UNKNOWN
before executing any further pipelined commands. A disconnect without
a reply is also ambiguous. Advise clients to reconcile before deciding
on a later operation. In particular, never blindly retry INCR or GETDEL.
A successful write requires a confirmed commit. A keep requires its own
validated receipt and never masquerades as a commit.

## Verification

- Compare actual RESP2 replies with the default combined adapter for
  each command, malformed options, conditions, legacy and inline TTL,
  binary and empty values, numeric limits, type replacement and deletes.
  Write in each deployment and read in the other after restart.
- Exercise the authenticated RPC with unauthorized or altered plans,
  unsupported decisions, over-limit records, reordered frames, missing
  half-close and lost replies. Check pin and admission release, failed
  dispatch, ambiguous commits, disabled defaults and cancellation.
- Test concurrent increments and conditional creates, follower ingress,
  catalog movement, single-group admission, leader changes, quorum loss
  and committed data after process replacement. Use separate hosts or
  isolated Linux containers with independent storage and compute faults.
- Run the race suites, lint, import guard, protobuf regeneration, Jepsen
  harness tests and scheduled stress matrix. Exercise Jepsen separately
  through the split path. Record completed and ambiguous operations and
  compare throughput, p99, RPC counts and bytes with combined mode.

## Rollout and rollback

Canary a dedicated namespace with clients that can handle explicit
temporary failures and unknown outcomes. Drain clients and reconcile
outstanding writes before replacing compute or revoking the writer grant.
Remove both flags to return to M2. Drain storage and restart it with
the existing combined configuration for a full rollback. No conversion
of persisted data or membership changes are required.
