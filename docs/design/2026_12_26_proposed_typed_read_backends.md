# Keep adapter read backends statically typed

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Pass store.MVCCStore through the request helpers. Retain identity checks, historical authorization and optional scanner selection. Narrow any callers that discarded the store type.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
