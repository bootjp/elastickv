# Call required MVCC read methods directly

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Remove redundant interface assertions for Exists, ScanKeys and ReverseScan. Preserve snapshot authorization, nil handling and optional pagination fallback. Guard the required methods against redundant capability probes.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.

## Type refactoring checklist

Each item is an independent change. The decision above covers only item 1.

1. Call required MVCC read methods directly (`design/read-request-methods`)
2. Keep adapter read backends statically typed (`design/typed-read-backends`)
3. Use typed maps for SQS throttle state (`design/typed-sqs-buckets`)
4. Use a generic ordered tree for in-memory MVCC (`design/typed-mvcc-tree`)
5. Resolve gRPC read capabilities at construction (`design/grpc-read-capabilities`)
6. Centralize optional coordinator forwarding (`design/coordinator-forwarding-ports`)
7. Group timestamp allocator capabilities (`design/tso-allocator-ports`)
8. Decode DynamoDB backup attributes with typed JSON (`design/typed-backup-attributes`)
9. Use standard integer limit constants (`design/integer-limit-constants`)
