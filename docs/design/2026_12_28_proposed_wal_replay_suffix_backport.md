# Backport WAL replay suffix handling

## Scope

Apply the WAL append fix reviewed in [#1737](https://github.com/bootjp/elastickv/pull/1737) to the v1-capable maintenance base `b1e30ce9c37ea1c924facbe96af4916fdf417696`. Use the existing ordered index list to avoid scanning the retained entry map on append. Overwrites remove the same suffix. The patch preserves the WAL bytes, snapshot readers and Raft commit rules of the maintenance base.

## Verification

Run the upstream regression tests on the maintenance base, then exercise an offline v1-to-v2 conversion, checkpoint, three-voter restart, and a Redis write with a TTL on isolated restored data. Compare logical row counts and digests before and after conversion.

Publish only the immutable SHA tag from the dedicated maintenance branch. Record the image digest and verify its GitHub-hosted build provenance.
