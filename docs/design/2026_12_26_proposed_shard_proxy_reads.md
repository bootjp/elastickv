# Share shard proxy timestamp and scan RPC dispatch

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Delegate unscoped latest-commit reads with group zero. Share the scan RPC setup and timeout for row and key scans. Keep generation bounds, explicit bound presence, reverse keys-only selection and decoding in the respective callers. Preserve nil-engine results and error wrapping.

## Verification and rollback

Run focused Go race tests for proxy reads, fences and bounds and repository lint. No wire or storage changes are expected. Revert the implementation commit to roll back.
