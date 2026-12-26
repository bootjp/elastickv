# Bound retained-entry scans during Raft WAL replay

Status: Proposed
Author: bootjp
Date: 2026-12-27

WAL replay currently scans every retained entry when it decodes a new entry.
On a long append-only WAL, replay takes quadratic time. MVCC recovery
provisioning exercises this path while rebuilding the committed WAL view.

Keep an ordered slice of the surviving entry indexes alongside the existing
lookup maps. An index greater than the last retained index appends directly.
An index at or below it locates the first affected position with binary search,
removes that suffix from the entry and digest maps, and appends the new index.
The slice records actual indexes, so gaps and large index jumps need no special
handling. The snapshot indexes remain separate.

For a WAL with N records, the append-heavy case takes amortized O(N) index
maintenance. An overwrite performs a binary search and visits only the removed
indexes. The slice stores one uint64 per retained entry and keeps its allocated
capacity after truncation, so the memory cost tracks the peak retained-entry
count during replay. The reader retains the same physical record sequence and
overwrite behavior. CRC checks, digest updates, snapshot validation, commit
validation and persisted formats use the existing rules.

Regression coverage compares surviving entries, per-entry digests and the
sequence witness after append, overwrite at the current last index, and
replacement of a sparse suffix.
Benchmark append replay at multiple sizes. Validate against a restored backup
before using this path for a storage format migration.
