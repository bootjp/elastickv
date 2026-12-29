# Isolate native storage access for verified WAL routes

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Keep one checked native storage boundary for verified WAL routes. Preserve the concrete storage requirement, current storage selection, lock ordering, empty and pending state handling and configuration, capture, snapshot and restore paths. Do not change WAL records or route validation.

## Verification and rollback

Run targeted race tests in `internal/raftengine/etcd`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
