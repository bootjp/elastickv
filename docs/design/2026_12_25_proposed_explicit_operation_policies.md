# Explicit transaction, restore and transfer policies

Status: Proposed
Author: bootjp
Date: 2026-12-25

## Scope

Several call paths encode a single decision as a variadic boolean or repeat
a capability check. Replace these conventions with named inputs and keep
the decision with the package that owns the state.

## Decisions and invariants

- Carry the timestamps, keys, ordered participants, route version and bypass
  keys of a multi-shard transaction in one plan through prepare and commit.
  Keep the caller's strict participant requirement independent of operation
  admission's unknown-outcome retry rule. Preserve primary-first ordering,
  identity retention and cleanup on definite rejection.
- Resolve the optional snapshot candidate validator once. A namespace floor
  requires that capability before consuming the reader. Ordinary recovery
  keeps its existing fallback order and checkpoint validation.
- Let distribution own split preflight initialization, plan validation,
  cursor advancement, scan order restart and completion. The adapter owns
  RPCs, budgets, leadership and admission checks, and checkpoint persistence.
  The fence still requires a previously persisted completion witness.
- Require an explicit promotion state in the ownership guard. Pass Raft admin
  options by name and use one group dial provider for migration checks.
  The dedicated timestamp group still skips migration checks.

## Verification and rollback

Run unit and race tests covering strict secondary outcomes, snapshot recovery,
split preflight, ownership, membership and CAS reporting. Check production
imports and lint. No wire or storage format changes are planned. Reverting
the implementation restores the old call sites without rewriting data.
