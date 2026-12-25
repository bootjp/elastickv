# Shared write validation and dump traversal

Status: Proposed
Author: bootjp
Date: 2026-12-25

## Decisions

- Resolve the ready route and shard once for point writes and mutation validation.
  Check the route timestamp floor before the S3 auxiliary floor. Expiration still
  selects the staged/live winner. Raft replay retains its existing admission rules.
- Carry Pebble write options, index, registration and timestamp policy together
  through mutation application and batch commit. Preserve lock ordering, stale
  replay checks, OCC and atomic metadata updates.
- Share keyed DynamoDB transaction reads at the caller's snapshot. Preserve missing
  keys in the read set, physical source locations, validation order, update-specific
  expression handling and conditional failure codes.
- Centralize optional dump directory validation, rooted access and resource
  lifetime. Encoders retain format-specific entry validation and ordering.
- Range scans are out of scope until #1691 merges.

## Verification and rollback

Exercise public write paths, fences and replay, DynamoDB transaction plans,
and valid, absent and malformed dump inputs. Run race tests and lint.
No storage or wire formats change. Revert the implementation to roll back.
