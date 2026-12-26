# Inventory a stopped MVCC data group before a v2 cutover

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

The v2-only server rejects legacy data at startup. The first step of
[the upgrade guide](../mvcc-v2-only.md) still requires collecting evidence
for every stopped voter and learner. Health checks cannot see an old copy
on a powered-off host. Starting recovery to discover its format can finish
an interrupted exchange and overwrite evidence. Issue #1659 requires a
read-only way to measure these local facts.

## Interface

Build a separate `cmd/elastickv-mvcc-inventory` binary. Accept one
`--raft-data-dir` pointing at an existing group directory in an isolated
stopped copy. Emit a single versioned JSON object, also on a recognized
inspection failure. Use decimal strings for 64-bit indexes and IDs so
that JSON consumers preserve them. Show measured facts, explicit unknowns
and stable blocker codes. Never print row values, keys, cursors, addresses,
raw WAL records, credentials, evidence contents or signing material.

Exit zero means that the local structural inspection completed without a
blocker. Return failure for missing evidence needed for this inspection,
unavailable ownership, malformed artifacts, an unreadable store, v1 or
unmarked data, unfinished work and inconsistent cuts. Distinguish a usage
error. A lagging applied index requires a replay drill. An applied index
ahead of commit is inconsistent. A snapshot ahead of the local FSM also
requires recovery on a different copy. Never call any result a safe
rollout, downgrade, deletion or start authorization.

## Evidence

- Take the native offline directory and WAL segment locks. Keep them
  through inspection, recheck the pinned files and release all resources
  on every exit. Use existing locks only. Some advisory locks require
  write permission on an existing file even though the command makes no
  persistent changes. Reject links, special files and ambiguous generations
  before opening a database. Avoid following untrusted paths or silently
  creating a missing directory, manifest or lock.
- Reuse the bootstrap reader's checks and read-only filesystem with an
  inventory-only lock implementation. The default Pebble lock truncates
  its file even for a read-only DB. In the standalone command on Linux
  and macOS, open only the existing regular, unaliased LOCK without
  creating or truncating it. Match Pebble's non-blocking whole-file
  fcntl lock. Check file identity and hold the sole descriptor until
  Pebble closes. Fail on contention or unsupported platforms. No other
  Pebble handle is opened in the inventory process. Keep normal startup
  and bootstrap operations unchanged.
- Confirm a matching
  Pebble comparer and format declaration. Read the durable applied index,
  activation index, term, group, lineage and configuration if present,
  history hold and cursor state, pending reclamation and format generation
  from the existing physical metadata. Do not infer activation from a
  marker. A fresh v2 group may have no historical activation. Report a
  missing declaration as v1 or unmarked, never as a fresh group.
- Reuse native WAL and snapshot parsing, including the matching snapshot
  and committed prefix, without the production restore or repair path.
  Show segment range, Raft term, commit and last index, snapshot index and
  term, generation digests and configuration from the snapshot and committed
  configuration changes. Inspect inline and referenced FSM payload headers
  separately from CRC checks. Flag legacy and unknown payload formats.
  A checksum alone cannot prove that a snapshot uses v2.
  Do not substitute a peer cache for membership.
  Keep an unknown configuration index distinct from the snapshot index.
- Surface pending restore, migration, WAL or received-snapshot publications.
  Report protection and encryption indicators separately. This command
  takes no keys or provision directory. Require separate verification for
  encrypted or protected copies, legacy artifacts and external receipts.
  Do not assert successful authentication or unique writer epochs.

## Boundaries

Retain the v2-only startup policy and archived v1 tool. Do not start a
node, replay mutations, install a snapshot, repair a WAL, acquire a writer
epoch or process a backup in place. Inspect only a stopped local copy.
Readers outside the copy, retained backups, external export cursors, the
nonce ledger, signatures, the release interval and fleet completeness are
operator checks. Describe these limits in every report and in the runbook.

## Tests

1. Use real temporary Pebble and native WAL fixtures. Cover fresh v2,
   historical activation, committed membership, retained snapshots and
   a restart. Compare names, contents, modes and modification times before
   and after success and failure. Seed a non-empty LOCK and compare its
   bytes, inode and mtime, including on contention with a separate
   process holding Pebble's native lock. Verify another owner can reacquire
   the locks after return.
2. Test v1/unmarked data, a mismatched comparer, absent files, pending
   preparation, undecodable evidence, unsafe paths, a running replica,
   invalid WAL, a legacy payload with a valid CRC, mismatched generations and conflicting indexes. Test JSON
   output and exit codes without exposing user data.
3. Run the binary on all members of a local stopped cluster, check the
   offline recovery fixtures, the import guard, race tests, lint and the
   ordinary Jepsen stress workflow. Production rollout remains outside
   this change.
