# Use a typed SQS ReceiveMessage result

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Carry a private message struct from successful receipt rotation through FIFO and standard delivery, partition scans and long polling. Use explicit JSON tags for the current field names. Keep required fields even when empty and omit optional message attributes and their checksum together. Project the same fields into Query XML without dynamic type assertions. Preserve the existing empty result, ordering, filtering, receipt semantics and storage format.

## Verification and rollback

Test JSON and Query XML responses with and without user attributes, run SQS race tests, lint and Jepsen Stress. Revert this PR as a unit to restore the map path. No migration is required.
