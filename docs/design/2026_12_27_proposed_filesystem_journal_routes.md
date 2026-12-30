# Centralize filesystem journal routing checks

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Centralize detection of the concrete shard store behind a narrow journal routing interface. Name the optional dispatcher capabilities. Resolve against current delegates, retaining unavailable routing errors for sharded stores and legacy single-group fallback for local stores. Do not broaden which stores must supply route evidence.

## Verification and rollback

Run targeted race tests in `internal/filesystem`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
