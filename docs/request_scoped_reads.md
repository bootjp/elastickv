# Request-scoped read capabilities

Adapters use `kv.ReadRequest` for data reads. `Get`, `Scan`, and the group,
key-only, reverse, and route-fenced variants require an opaque `kv.ReadSnapshot`.
Passing an integer timestamp fails to compile. The storage engine's `GetAt` and
`ScanAt` remain explicit historical MVCC primitives.

Create a fresh request at protocol ingress, use its context for all operations,
and close it when the response completes:

```go
request := kv.NewReadRequest(ctx, coordinator, backend, tracker)
defer request.Close()
ctx = request.Context()
snapshot, err := request.Latest(ctx, "object read", bucketKey, objectKey)
if err != nil {
    return err
}
value, err := request.Get(ctx, snapshot, objectKey)
```

`Latest` fences the relevant committed log before choosing the applied timestamp
and obtaining the existing timestamp-authority stamp. A failed fence does not
fall back to a follower-local watermark. `LatestTargets` retains explicit
physical group identity for grouped reads and combines keyed targets with
explicit physical targets without replacing a key fence with a global one.
Stores that can prove group coverage return the committed floor and the actual
fenced group identities together. The issuer never reconstructs group authority
from a second, potentially changed route lookup. A keyed capability only permits its
fenced keys or groups; a range needs proof that all its groups are covered.

Snapshots are bound to one request and backend. Zero, foreign-context,
foreign-request, and closed-request snapshots fail before accessing storage.
Derived contexts must preserve the request context. Copying a token does not
extend its lifetime. Multiple reads within a request may intentionally share a
snapshot; it is not a single-use token. Cancellation suppresses late results.
`Close` cancels and joins in-flight reads and child scopes before releasing the
shared MVCC retention pins. S3 admin streaming transfers ownership to the reader,
which must be closed by its caller. Blocking Redis XREAD uses a child scope for
initial dollar-ID resolution and each polling read. SQS receive preflight and
each scan/delivery attempt also use bounded child scopes. BZPOPMIN likewise owns a child
scope through each pop attempt, including its transaction commit. Those children close before
waiting for updates, so an idle command retains cancellation ownership without
retaining completed polling snapshots or their GC pins.

## Scan page limit

`ELASTICKV_SCAN_PAGE_LIMIT` controls the maximum number of rows in one scan page. The default is 1,024. Set a positive integer to override it. An absent, invalid, or nonpositive value uses the default.

`Scan` and `RawScanAt` reject requests above the configured limit. Redis key enumeration reads storage in bounded pages, and `SCAN` caps each reply while retaining its continuation cursor. DynamoDB `Scan` and `Query` can return a shorter page with `LastEvaluatedKey`. S3 object listings, SQS queue scans, and live backup also use the limit for storage pages. Operations that return a complete collection can assemble several pages.

Replica-to-replica reads paginate at this limit and preserve the read timestamp and route fence. Configure the same value on all replicas. During a rolling upgrade from versions that allow 1,025 rows in an internal raw scan, keep the limit at 1,025 until all replicas issue bounded requests. The replicated FSM keeps its protocol-defined scan budgets so a local environment variable cannot change apply results.

## Migration boundary and historical reads

Existing private, version-aware adapter helpers retain numeric `At` parameters.
Their compatibility bridge resolves only snapshots already issued by the current
request. Unknown numbers are rejected; lookup cannot mint a latest snapshot.
Public HTTP, Redis, gRPC, and admin data entry points install fresh scopes even
when their caller already has one. Source guards restrict compatibility calls to
an explicit function allowlist and require public data entry points to own scopes.
New adapter code uses the typed ports directly.

Unscoped internal `At` helpers retain the historical contract for maintenance and
version-oriented callers. This is an incremental adapter API migration, not a
removal of the historical storage engine API. Explicit historical issuance is
limited in adapters to audited protocol choices: DynamoDB eventual reads,
committed snapshot seals and idempotency versions, S3 continuation snapshots,
and immutable blob versions. Cross-store blob reads create their own child scope.
Manifest-selected S3 part/ref versions use exact-key historical child scopes
after validating the parent metadata timestamp was issued. This does not expand
the metadata token to other keys. Lua physical-limit scans use the same typed
read ports, including their cancellation and lifetime checks.
Internal raw RPCs accept explicit historical versions and issue a local capability;
capabilities are process-local and are not network authentication credentials.

A future latest endpoint must install an ingress scope and call `Latest`, rather
than treating an arbitrary historical version as fresh. The compile-failure test,
source guards, and runtime request-lifetime tests enforce these boundaries.
