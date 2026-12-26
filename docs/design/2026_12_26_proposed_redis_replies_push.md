# Share Redis reply encoding and list push forwarding

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Encode one redisResult in a single writer. Keep standalone cardinality checks and the EXEC array envelope at their callers. Share leader lookup, argument conversion and timeout handling for LPUSH and RPUSH. Preserve direction, argument order, request cancellation and errors.

## Verification and rollback

Run focused Go race tests for RESP replies and list forwarding and repository lint. No wire or storage changes are expected. Revert the implementation commit to roll back.
