# Exercise v2 commit timestamp repair on reopen

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem

Three Pebble restart tests write an old timestamp to the untagged
`_meta_last_commit_ts` key. The v2 store reads a different physical key.
The live marker therefore remains current and all three tests can pass
without the repair path in `findMaxCommitTS`. The registry cases also
decode metadata as if it were an ordinary version in the retired layout.

## Scope

- Keep the three scenarios and their existing conflict, value and scan
  assertions. Share setup and use the active store's tagged metadata key.
- Prove that the stored timestamp is current before injection, stale
  after the synced write, and repaired on disk as well as in memory on
  reopen. A second automatic repair must not conceal a missing write.
- Keep a real writer registry row in the two registry cases. Check its
  bytes after restart as well as visibility of the user data.
- Restrict changes to tests. Preserve the storage layout, recovery
  algorithm and timestamp rules described in the
  [MVCC key design](2026_12_11_proposed_memcomparable_mvcc_keys.md).

## Validation

Use temporary overlays to simulate trusting stale metadata and returning
a corrected timestamp without persisting it. Compare all three tests before
and after the fix. Run the store race tests and linter.

## Result

The restart fixture verifies the tagged v2 marker before the test write,
after lowering it to 5, and immediately after reopening the store. It also
checks the recovered in-memory timestamp. The two registry cases read the
stored writer row back byte for byte.

The three affected tests passed eight consecutive race-enabled runs.
The store package passed 652 top-level tests with the race detector.
A subprocess helper and an external power interruption case skipped.
The package linter reported no issues. The original tests passed both
temporary faults. All three updated tests caught both omitted repair and
a repair that failed to write the corrected marker.

## Additional regression coverage

Compare the entire stored marker with the eight little-endian bytes
expected by offline readers. A separate test seeds a durable point with a
nonzero high word and logical counter and a stale marker at 5 in
Pebble's crashable memory filesystem.
Immediately after repair it discards unsynced writes, opens the clone
read-only and checks the raw marker without running another repair.
This exercises the simulated crash boundary. The restart tests place
the greatest timestamp inside a multi-key range and check a user key
whose bytes exactly match the real registry row under a different tag.
A full-width conflict spans the newest version after a real restart.
A prefix deletion with no matching keys exercises the opposite order.
The tagged marker then exceeds all remaining points and must survive.
The full timestamps and their lower words disagree about which value
is newer in both cases, detecting a truncated comparison.
Check stale writes on both sides of the low-word rollover and allow
a write starting at the latest commit. Repair must also survive the
simulated crash in both sync and nosync Raft apply modes.
