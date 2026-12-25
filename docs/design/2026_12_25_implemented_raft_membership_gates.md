# Shared Raft membership checks

Status: Implemented
Author: bootjp
Date: 2026-12-25

## Motivation

Protocol checks and encryption registration depend on the Raft admin gRPC
package just to name two hooks. Each protocol gate also repeats the rules for
calling the next hook. Repeating an add-only hook on promotion could mutate
the writer registry a second time.

## Design

Move AddHook and PromotionHook to `internal/raftmembership`. A Gate runs its
required check before forwarding the member ID, address and context. The first
error stops the chain. Promotion stops at the first add-only hook. The
adapter owns each protocol probe, and the server assembles the hooks.

For data groups, check transaction attempt support, namespace admission and
migration protocols in that order. Addition then checks prepare evidence and
runs any encryption registration. The dedicated TSO group keeps its add-only
path. Keep both the namespace lock and the admin server's serialization of
checks with the proposal.

Use one OperationalServices configuration to register Raft admin and health.
Keep the unnamed service leader-gated and peer-local services available on
followers. Forward the existing version CAS capability. A health reader takes
precedence over local state. Preserve engines without administrative support.

## Validation and rollback

Exercise hook order, rejection, promotion, TSO isolation, health and CAS reporting
through unit tests and in-process gRPC calls. Check that adapters and encryption
wiring no longer import raftadmin. Reverting the code restores the previous
composition without a storage migration or wire change.
