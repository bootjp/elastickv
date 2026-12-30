# Verify the FSM header independently on restart

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Problem

For #1637, a replica whose Pebble applied index lies between the selected
snapshot and the WAL commit still reads every byte of the snapshot to
recover its clock ceiling and encryption state. The encryption startup
guards can repeat this work. A footer alone cannot establish that the
header survived intact.

## Decisions

Keep one replaceable, local restart record in each group's FSM snapshot
directory. Bind a bounded prefix of the exact snapshot stream to the group
ID, Raft term and index, EKVT checksum and payload length with a versioned
SHA-256 digest. Store only the digest. The prefix covers the largest
accepted KV header, including the cutover and encryption checkpoint. No
user bytes are copied to the record. The digest detects accidental damage.
It grants no authority to select a snapshot or authenticate a WAL.

Capture the prefix while serializing a local checkpoint. Use atomic file
replacement. Losing a record or observing a record from a different
publication after a crash costs one verified read. A missing or mismatched
record always takes the full CRC32C path. Refresh it only from a stream
whose CRC matches the selected token. Read-only preflight never repairs
files. Keep the record local, outside Raft messages and backups.

On ordinary restart, select the WAL and check the durable applied index
as before. Check the length and footer on the opened snapshot, then verify
the prefix and parse just those verified bytes. Reuse the same check for
header-only encryption guards. Before allocating encryption epochs, probe
the offline Pebble applied index in read-only mode. Verify a committed
WAL tail if Pebble is ahead of the snapshot. An uncertain index, pending
restore, external origin or selected snapshot generation requires a full
CRC check before changing the sidecar. Do not clean temporary files or
rename unreadable snapshots in the preflight selector. Mirror recovery
of a pending normalization backup under its original name, even if a
replacement already exists. The engine still makes its own decision
after opening the WAL and store.

Retain full validation for restore, export,
transfer, protected recovery proofs and other consumers of the body.
Damage confined to an unused body may therefore be detected later, when
the artifact is verified for use. Preserve the replay of committed entries
and volatile state. No change to the snapshot or WAL formats is required.

## Verification and rollback

Exercise publication interruptions, stale and foreign records, damaged
headers, footer and body corruption, stale Pebble, encryption checkpoints
and WAL tail replay. Measure bytes read and elapsed time with a multi-GiB
snapshot. Run the Go suite, lint and Jepsen stress workloads.

An older binary ignores the record and checks the entire snapshot.
