# Group timestamp allocator capabilities

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Separate typed allocator capabilities from the timestamp hot paths. Resolve against the active allocator, including runtime replacement. Preserve issuance, durable floors, lease fallback and fail-closed behavior.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
