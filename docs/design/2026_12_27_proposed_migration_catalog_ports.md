# Share migration catalog capability checks

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Resolve the catalog owner's current engine, term-fenced proposer and metadata store once per terminal proposal. Share the checks across commit and abort while preserving reservation-specific validation and error classes. Keep admission, proposal, witness and decision semantics intact. No caching across runtime changes.

## Verification and rollback

Run targeted race tests in `internal/server`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
