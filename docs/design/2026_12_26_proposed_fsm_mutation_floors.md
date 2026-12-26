# Share mutation readiness and route floor checks

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Extract only the shared suffix after deduplication and path-specific reserved-key and fence checks. Check target readiness before snapshot floors. Consult the live floor only for an unpinned request. Preserve the transaction lock path and its intentional write-fence exception. Keep the error order deterministic.

## Verification and rollback

Run focused Go race tests for mutation validation, migration and snapshot floors and repository lint. No wire or storage changes are expected. Revert the implementation commit to roll back.
