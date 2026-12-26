# Decode DynamoDB backup attributes with typed JSON

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Decode DynamoDB public attribute tags and payloads into typed values at the JSON boundary. Preserve number spelling, binary, sets, nested maps and lists, strict type and null checks and item key encoding.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
