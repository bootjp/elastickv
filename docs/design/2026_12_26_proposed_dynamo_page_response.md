# Share DynamoDB Query and Scan page responses

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Use one response writer for successful queryOutput pages including metrics, item counts and optional LastEvaluatedKey. Leave validation, lease checks, read timestamps, pagination and error handling in their existing paths.

## Verification and rollback

Run focused Go race tests for pagination, counts and optional keys and repository lint. No wire or storage changes are expected. Revert the implementation commit to roll back.
