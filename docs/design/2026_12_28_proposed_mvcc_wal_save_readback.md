# Reduce authenticated Raft WAL save readback allocations

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

Ordinary authenticated WAL saves reread the retained WAL after synchronization. The native decoder validates framing and CRCs and materializes each record. Decoding an Entry inside that record then allocates and copies its payload again. The additional copy grows with retained history and competes with request handling and timestamp lease renewal.

PR #1737 reduces suffix truncation work while reconstructing the log. It still leaves the nested payload copy on every save.

## Decisions

Use a save-only decoder that parses the canonical Entry envelope and retains a capacity-limited slice of the native decoder's independently owned record data. Preserve every field's presence. Use the standard protobuf decoder for unfamiliar wire layouts, unknown fields, unsupported values and malformed inputs. Differential verification compares acceptance, protobuf equality, and deterministic output.

The resulting log continues to come from the synchronized WAL. Preserve native framing and CRC checks, physical witnesses over all retained bytes, zero-tail inspection, prepared-record matching, HardState validation, and receipt publication ordering. Leave startup, checkpoint, redo, and offline baseline decoding on the existing path. No wire, persistence, or receipt format changes are required.

On full scans the native decoder still reads and materializes all records. This milestone removes the nested payload copy for canonical encodings. For a single segment, new or changed uncommitted entries still need independent copies for the mutable journal projection. See the [decoder continuation design](2026_12_28_proposed_wal_decoder_continuation.md) for reuse and measurements. Physical verification remains proportional to the retained WAL.

## Verification and rollback

Compare the optimized and standard decoders across canonical and fallback encodings, including optional-field presence and record data ownership. Run the existing recovery, rollover, crash, and corruption tests. Measure readback time and allocation volume with small and 42 MiB retained histories. Revert the decoder hook to restore the previous implementation.

## Parallel physical readback

An advancing save computes two physical witnesses over the same prefix because the on-disk witness includes the segment length before its bytes. For a large prefix, hash the existing bytes concurrently under the two original headers, using one file read and two bounded buffers. Each hasher consumes every byte in the original order. Keep the sequential path for small prefixes and single-processor execution.

Append verification, segment rollover, zero-tail checks, and recovery retain their current behavior. No thread or buffer outlives the readback. Compare both witnesses with sequential hashing and exercise truncation, corruption, and concurrent execution. Measure complete synchronized save and readback latency separately.
