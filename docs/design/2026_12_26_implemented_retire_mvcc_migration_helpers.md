# Retire unused MVCC migration helpers

Status: Implemented
Author: bootjp
Date: 2026-12-26

## Scope

Commit 486425160 removed the offline v1-to-v2 builder. Its directory
creation helper, internal/atomicdir.Mkdir, had no remaining callers.
Remove only that helper. Keep the pinned-parent operations used by
snapshot exchange, recovery and metadata publication.

The offline snapshot builder in internal/backup emits EKVPBBL2. It tags
each user key, escapes embedded zeros, terminates the segment and appends
the inverted commit timestamp. The old encodeMVCCKey helper constructed
only the normalized input to decodeSnapshotEntry. Only tests called it,
so its layout test could pass even when the real builder wrote incorrect
bytes.

## Changes

- Remove encodeMVCCKey. Assert exact v2 bytes from snapshotBuilder.Add
  with an embedded zero and check decoded key, timestamp, flags, expiration
  and value through the v2 reader. Use the same decoding path in the Redis
  fixture instead of reconstructing the normalized key.
- Replace the test-only startup replay publisher with direct JSON fixtures
  in a private temporary directory. Keep the generated reader checks for
  valid records, invalid scope, mismatched cuts and malformed JSON.
  Exercise the startup rejection of an unfinished v1 migration.
- Keep production startup checks, the v2 writer, snapshot decoding and
  on-disk formats unchanged. No exported API outside internal packages
  changes.

## Verification

Check repository references across platforms, run the backup and startup
replay tests with the race detector and run lint. Verify the layout test
detects an invalid user-key tag. Compare reachability against main.
