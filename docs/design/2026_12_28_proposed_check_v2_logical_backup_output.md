# Check v2 keys through logical backup and offline audit

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

`TestV2PrefixKeysFlowThroughLogicalBackup` enables the Redis adapter but
supplies only unrecognised keys with indistinguishable values. It checks
neither the files nor the report. Losing every record can still pass.
In the same reader, the Raft control prefix already classifies the
rebased logical rules marker. A second key comparison is redundant.

## Scope

- Share the checksummed v2 fixture writer within the reader tests. Keep
  the existing raw and FSM framing cases, embedded zero, and checksum
  failure coverage.
- Feed the decoder real Redis string keys where one is a prefix of its
  neighbour and has two different versions. Assert the newest bytes for
  each file, exact counts and the audit's classification of real internal
  history. Preserve v2 physical order.
- Rely on the operational key classifier in the tag-zero branch. Preserve
  [the rebased marker contract](2026_12_11_proposed_memcomparable_mvcc_keys.md)
  in `emitRawEntry`. Accept the canonical marker without emitting it.
  Reject a malformed marker and a different protected control row, even
  with a valid checksum.
- Leave persisted data, the store, routing, the v1 reader and the logical
  decoder policy unchanged.

## Validation

Run the backup tests with the race detector and lint. Use uncommitted
overlays to check that dropping rows, losing audit counts or skipping
marker validation fails the relevant assertion.
