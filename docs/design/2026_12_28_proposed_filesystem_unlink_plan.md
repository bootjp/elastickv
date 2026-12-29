# Plan unlink updates before transaction submission

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Plan namespace changes before dispatch

Keep name validation, the read timestamp, parent and target lookup,
read observations and type checks in their existing order. Separate the
construction of namespace changes from their dispatch. Return a small
private plan containing the ordered writes, read set and optional chunk
reclamation work.

Reuse the existing file link and orphan logic. Empty directory removal
must still update the parent link count and remove its child's metadata.
Preserve one time sample for inode timestamps, directory version updates,
usage accounting and any intent deletion in the same transaction.
Planning can perform the existing reads. It must never dispatch or
reclaim chunks.

## Verification

Only reclaim committed orphans after a successful namespace transaction.
Keep best-effort cleanup semantics and the original error precedence.
Check hard links, last references, directories, invalid requests, usage,
intent keys, failed transactions and read-set conflicts. Run filesystem
tests under the race detector followed by the scheduled Jepsen suite.
