# Keep RawKV reverse scans key-only through storage

## Problem

`RawScanAt` accepts `reverse` and `keys_only` together. The current adapter obtains a value scan and extracts keys in this case, including when it uses a route fence or an explicit group. This makes the storage layer copy or expand values that the response discards. A proxy can also request a value scan even though the client asked for keys only.

## Design

Reverse key scans have a dedicated entry at the RawKV receiver and a key-only scan capability at the storage layer. The receiver passes the request-owned read snapshot to the typed reverse-key read port. The Pebble implementation uses the existing ordered page with both `reverse` and `keysOnly` set. The memory implementation uses the same reverse iterator and MVCC visibility checks as value scans and omits value copies. Store implementations that lack the key-only capability return `Unimplemented` for this request.

The key-only projection is scoped to the reverse scan request. Local, leader-routed, and sharded reads reuse the existing route selection, explicit-group readiness, owner filtering, lock resolution, and limit logic. Internal rows carry the key and route metadata with an empty value. Proxies send both existing protobuf flags through each page request and keep the route fence and route bounds.

Candidate discovery for a migrating route uses key-only reverse scans for both live and staged keys. It still resolves the winning committed version before exposing a key, including when a tombstone covers an older live row. Reads of transaction locks and point or MVCC-version reads required for ownership and visibility remain valid. Pebble still reads and authenticates a stored record before using its tombstone and expiry fields. The projection skips decompression and value copying for ordinary eligible rows.

The public RPC, protobuf fields, stored record format, MVCC visibility rules, and Raft commands remain unchanged. Older serving peers can still use the previous implementation during a rolling upgrade even though new peers send `keys_only`.

## Verification

- The `RawScanAt` Pebble regression rejects value scans in the backend and verifies descending pagination over overlapping binary prefixes. It checks `has_next`, the exclusive end within a prefix family, tombstones, expiry, and versions newer than the read timestamp.
- Standalone, explicit-group, route-fenced, staged-visibility, and forwarded requests have targeted regression coverage. Race-enabled scan tests passed in `adapter`, `kv`, and `store`. The Redis Jepsen workload tests passed 104 tests and 226 assertions.
- A local Pebble benchmark with 1,024 rows and 64-byte values measured approximately 149 kB per operation for the reverse value scan and 84 kB for the reverse key scan. These are medians from three one-CPU samples.
