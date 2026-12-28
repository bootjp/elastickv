# Use a typed leader version cache

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Decision

Use a synchronized string-to-entry map with typed lookup, reservation and conditional publication. Preserve negative caching, exact TTL boundaries and probe identity. Never hold a cache lock during network or clock calls. Test expiration, concurrent reservation and late completion against a replacement.

## Verification and rollback

Run targeted race tests in `adapter`, repository lint and Jepsen Scheduled Stress Test on the PR head. Revert the complete PR to roll back. No stored data or wire changes are planned.
