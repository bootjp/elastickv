# Bound ShardStore scan result preallocation

Status: Proposed
Author: bootjp
Date: 2026-11-30

## Problem

[Issue #1581](https://github.com/bootjp/elastickv/issues/1581) records a Linux/amd64 process exit from `panic: runtime error: makeslice: cap out of range` in `ShardStore.scanRouteAtForward`. The scan allocated a result slice with `capacity = limit` before reading its first page. A caller may use `math.MaxInt` to request all matching rows, as the Redis `KEYS` path does. The logical result limit is not a safe allocation hint; even an empty range can panic. The incident's actual runtime limit was not captured, so the source and local reproduction establish the failure mechanism, not the exact production input.

The same preallocation pattern occurs in seven `ShardStore` result collectors: forward KV scan, key-only leader scan, key-only refill, filesystem-usage KV and key owner filters, S3 auxiliary owner filtering, and staged-visibility scan. The latter can run in either direction. The ordinary reverse scan delegates to local, leader, or proxy implementations; the store layer already bounds its own initial scan capacity.

## Contract

- `limit <= 0` continues to return no rows.
- Positive `limit` continues to bound the number of returned rows, not the size of the first allocation.
- A large positive `limit` may return more than 1024 rows. No pagination, ordering, routing, filtering, or read-fence semantics change.
- Empty scans must not allocate proportionally to `limit` or panic before reaching storage.

Redis Software's [cluster command table](https://redis.io/docs/latest/develop/using-commands/multi-key-operations/) scopes `KEYS` to the current shard when its OSS Cluster API is enabled and to all shards when that API is disabled. This change does not alter elastickv's routing scope to imitate either mode. Within the scope selected by the existing route logic, it does not silently truncate results.

## Design

Add a private `scanResultInitialCapacity(limit)` helper in `kv`: return zero for nonpositive limits and `min(limit, 1024)` otherwise. Apply it only to the seven result-slice allocations. Keep the original `limit` for page reads, remaining-count calculations, termination, merging, and truncation. The 1024 hint matches the existing `store`-layer scan preallocation bound without exporting a new cross-package API.

Changing the physical page limit is out of scope. It would require revisiting cursor advancement, short-page termination, and lock/owner-filter evidence. Starting every slice at zero would also avoid the panic but needlessly reallocates common small bounded scans.

## Verification

`TestShardStoreScanLargeLimit` checks four rows across two routes for forward and reverse unbounded scans, empty ranges, and finite page boundaries. `TestShardStoreScanKeysLargeLimit` covers the key-only refill path. `TestShardStoreScanInitialCapacityDoesNotLimitResults` inserts 1025 rows and checks exact order and count for limits `-1`, `0`, `1`, `1024`, `1025`, and `math.MaxInt` through `ScanAt`, `ReverseScanAt`, and `ScanKeysAt`. `TestShardStoreStagedVisibilityScanLargeLimit` checks live and staged keys in both directions with unbounded and one-row limits.

Before the fix, the first test reproduced the issue's panic in `scanRouteAtForward`, and the key-only test reproduced it in `scanKeysWithRefill`. After the fix, the focused tests and `go test ./kv` pass. The full suite required permission to bind local test listeners; the restricted sandbox failed unrelated listener tests with `bind: operation not permitted`. `golangci-lint run ./kv --timeout=5m` reports zero issues. Existing staged-visibility, filesystem-usage, S3 auxiliary, and read-fence tests remain relevant regression coverage for the other allocation sites.

## Residual risk

This bounds only speculative preallocation. A request that genuinely returns many rows can still consume memory proportional to its results and produce a large RPC response. Any hard response-size or streaming limit is a separate API and protocol decision; silently reducing the current logical result limit would change behavior and is not part of this fix.
