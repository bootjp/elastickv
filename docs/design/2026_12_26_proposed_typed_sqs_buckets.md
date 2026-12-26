# Use typed maps for SQS throttle state

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Use typed keys and values around sync.Map for buckets and queue epochs. Preserve atomic load-or-store, identity-based compare-and-delete and all existing lock ordering. Limit runtime type checks to the container boundary.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
