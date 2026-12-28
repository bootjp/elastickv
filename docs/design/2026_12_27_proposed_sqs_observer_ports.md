# Bind optional SQS throttle observers during configuration

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Resolve rejection, cutoff and gauge-reset observers when applying the observer option. Retain nil handling, option replacement and the fallback paths for observers implementing only some methods. Keep queue metrics and throttle decisions unchanged.

## Verification and rollback

Run targeted race tests in `adapter`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
