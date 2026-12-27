# Measure final SQLite reads on FUSE

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

The SQLite client uses the filesystem final-read checker but omits the observation metadata it consumes. Run #1421 therefore left the deadline verdict unknown for all 128 SQLite registers despite successful reads.

Share the monotonic observation loop across both clients. Include SQLite's lock wait in the elapsed time, serialize the full read as before, and count each SQLite attempt once. Keep its 32-attempt cap and retry predicate separate from the filesystem mount extension policy. Stop retries at the shared 30-second deadline. A late success retains its value and records a missed deadline. A timeout cutting short retries for a missing database cannot establish loss.

## Verification and rollback

Test retries, deadline overruns, data loss and normal reads. Run both client suites and repeat the 30-minute SQLite workload. Check each register's consistency and availability independently. Reverting the client and observer changes restores the old history format. There are no server or storage changes.
