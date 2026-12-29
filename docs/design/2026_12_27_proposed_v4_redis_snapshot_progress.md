# Separate V4 Redis snapshot progress from identity activation

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

The protected split test waits for the destination snapshot to include the Redis writes before stopping the leader. Its progress helper currently repeats the initial pair of commit timestamp fence and migration version identity activations. The latter is only admissible for a fixed group with an initial catalog and no migration history. After the split, the state machine can return `ErrVersionCASUnavailable`. A later retry can still observe a completed snapshot, masking the rejected proposal.

## Decision

Keep the startup sequence and its version proof intact. Separate the post-split snapshot wait from startup. When the snapshot is behind, propose only the already enabled commit timestamp fence, which has idempotent apply semantics. Take a fresh data admission for the attempt and check both proposal and apply results. Check that the commit timestamp fence and migration version identity are already active so the new path cannot hide a missing activation. Keep the original applied index as the minimum required snapshot index and verify it before stopping the leader.

This change is confined to the test harness. It does not relax admission, modify the state machine, change snapshot frequency, extend deadlines, or skip the Redis, failover or restart assertions.

When the wait fails, retain the original error and report the required, applied and snapshot indexes, the Raft term, elapsed time, and the number of progress attempts. Record both the parent and wait context errors before cleanup. A proposal can report cancellation even if both contexts are still live, so the diagnostic should describe the observed state without assigning a cause.

## Verification and rollback

Use a recording engine to reproduce the unwanted post-split activation even when the first successful entry advances the snapshot. Verify that a snapshot already covering the required index needs no proposal and a missing identity marker fails closed. Run the focused tests and the multi-peer split test with the race detector, repository lint and Jepsen Scheduled Stress Test. Revert the test-only change to roll back.
