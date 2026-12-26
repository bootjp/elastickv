# Resolve gRPC read capabilities at construction

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Resolve optional store and coordinator read methods into named interfaces when constructing the server. Preserve group and read fence preference, unsupported fallbacks and nil handling. Exercise both plain and sharded reads.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
