# Check snapshot publication when object claims fail

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

The snapshot offload protocol in [the offload design](2026_07_19_partial_physical_snapshot_object_offload.md)
requires an exclusive payload claim through manifest commit. The manifest
also has its own claim. `PublishStore` already requires both claim acquisition
and refresh at compile time. A private runtime conversion survives only for
test decorators. Its test still passes if publication stops claiming objects.

## Scope

- Remove the unused production conversion. Embed `PublishStore` in publication
  test decorators and keep the restore counter on the narrow `ObjectStore`.
- Replace the conversion test with calls to `PublishPersistedSnapshot` using
  real persisted input and a local store. Inject a non-retryable acquisition
  error separately for the exact payload and manifest keys.
- Require the cause and no returned or newly stored manifest. A rejected
  payload claim must prevent an upload. A rejected manifest claim may leave
  the uploaded payload, but its claim must be released for the next publisher.
- Keep the production claim protocol, retry rules, retention, persisted
  formats and restore interfaces unchanged.

## Validation

Run the snapshot offload package with the race detector. In temporary
overlays, bypass each publication claim separately and check that the new
tests catch both omissions. Check the package with the repository linter.

## Result

Publication test stores now embed `PublishStore`. The restore counter
requires only `ObjectStore`. The unused production conversion and its
test are gone. The replacement checks both rejection paths, including the
payload claim while manifest acquisition fails and reacquisition afterward.

All 148 top-level tests passed under `go test -race ./internal/snapshotoffload`.
The new test passed ten consecutive race-enabled runs. The package linter
reported no issues. Temporary overlays confirmed that the previous test
passed with either claim bypassed. The new test detected both omissions
and a premature payload release.

## Additional regression coverage

The rejection cases cover fresh uploads and republication of the same
snapshot. Each rejected key must be tried once and return its original
error without matching `ErrObjectClaimed`. Existing object bytes must
survive, and both keys must be available for a later claim. Record
claim, read, put, refresh and release operations in order so reacquisition
and same-content writes cannot hide an interruption or an unclaimed
upload. Reuse must be verified under the payload claim. Canceling
the publisher as the manifest claim fails must still release the
payload for a new caller. Both a size mismatch and a single changed
byte at the original length must fail before manifest acquisition,
preserve the stored bytes and leave the claim available. Verify the
checksum supplied by HEAD when available. Only a matching size with
no digest needs a body read. A known conflict must never start a PUT.
Even a matching metadata digest cannot override a shorter or longer
content length.
