# Centralize optional coordinator forwarding

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Name and share optional forwarding contracts and resolve related methods together. Keep Inner replaceable and preserve entry-specific error and fallback behavior. Test decorators and missing capabilities.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
