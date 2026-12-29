# Share typed SQS SendMessage results

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Use a private result struct with JSON and Query XML tags for standard sends, FIFO sends and deduplication hits. Project its fields directly into FIFO batch entries. Preserve the empty attribute digest in JSON and omit it in XML. Keep the sequence number optional and preserve FIFO decimal formatting. Do not change retries, routing, storage, admission or transaction boundaries.

## Verification and rollback

Run SQS race tests including JSON and XML wire checks, lint and Jepsen Stress. Revert the whole change to restore map responses. No migration is required.
