# Reuse SQS batch handlers and age-index pagination

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Decision

Use the existing Query protocol cores for JSON DeleteMessageBatch and ChangeMessageVisibilityBatch after URL decoding. Keep request validation, queue existence and throttling before per-entry errors. Share the by-age page loop across legacy queues and partitions. Keep each prefix, parser and deletion path separate. Reset the budget per walk and retain the same read timestamp and continuation key.

## Verification and rollback

Run focused Go race tests for batch error isolation, throttling and retention and repository lint. No wire or storage changes are expected.

Roll back the reaper implementation and its legacy read scopes together.
For a squash merge, revert the entire squashed change. If individual commits
are retained, revert the scope update and the implementation in one change,
in that order. The four original callers need their original scopes back.
Before publishing the rollback, run
`go test ./adapter -run 'TestAdaptersRequireCapabilityReadPorts|TestCapabilityReadPortGuard|TestSQS'`.
