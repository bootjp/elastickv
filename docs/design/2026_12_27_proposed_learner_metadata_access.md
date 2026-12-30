# Centralize learner metadata access

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Require Raft control metadata through one checked learner accessor on the current store. Retain applied-entry requirements, validation order, unsupported-store errors and receipt semantics for protected and MVCC learner operations. Avoid caching mutable stores or treating optional capabilities as mandatory for unrelated operations.

## Verification and rollback

Run targeted race tests in `kv`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
