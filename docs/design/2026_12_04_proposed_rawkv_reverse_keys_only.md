# Keep RawKV reverse scans key-only through storage

## Problem

`RawScanAt` accepts `reverse` and `keys_only` together. The current adapter obtains a value scan and extracts keys in this case, including when it uses a route fence or an explicit group. This makes the storage layer copy or expand values that the response discards. A proxy can also request a value scan even though the client asked for keys only.

## Design

Give reverse key scans a dedicated entry at the RawKV receiver and a key-only scan capability at the storage layer. The Pebble implementation uses the existing ordered page with both `reverse` and `keysOnly` set. The memory implementation uses the same reverse iterator and MVCC visibility checks as value scans and omits value copies. Store implementations that lack the key-only capability return an unsupported error for this request.

Carry the key-only projection through the existing reverse scan orchestration for local, leader-routed, and sharded reads. Reuse its route selection, explicit-group readiness, owner filtering, lock resolution, and limit logic. Internal rows may carry the existing key and route metadata with an empty value. Proxies send both existing protobuf flags through each page request and keep the route fence and route bounds.

Candidate discovery for a migrating route uses key-only reverse scans for both live and staged keys. It still resolves the winning committed version before exposing a key, including when a tombstone covers an older live row. Reads of transaction locks and point or MVCC-version reads required for ownership and visibility remain valid. Pebble still reads and authenticates a stored record before using its tombstone and expiry fields. The projection skips decompression and value copying for ordinary eligible rows.

The public RPC, protobuf fields, stored record format, MVCC visibility rules, and Raft commands remain unchanged. Older serving peers can still use the previous implementation during a rolling upgrade even though new peers send `keys_only`.

## Verification

- Exercise the public `RawScanAt` entry with a backend that rejects value scans and a Pebble store containing binary keys with overlapping prefixes.
- Verify descending pages use the last key as the next exclusive end and return the entire visible sequence once. Check `has_next`, an exclusive end within a prefix family, tombstones, expiry, and versions newer than the read timestamp.
- Verify standalone, explicit-group, route-fenced, and proxied requests use the key-only projection. Exercise staged visibility and lock resolution through the existing tests.
