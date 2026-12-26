# Use standard integer limit constants

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Replace repeated architecture-dependent max-int bit arithmetic with standard constants. Retain range guards and explicit width conversions at protocol boundaries. Test codecs, admission and transaction key decoding.

## Verification and rollback

Run focused race tests, repository lint and the full Jepsen Scheduled Stress Test on the PR head. No data migration or wire change is planned. Revert the complete PR to roll back.
