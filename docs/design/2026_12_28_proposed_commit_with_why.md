# Preserve the reason for each change

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Goal

A diff shows which lines changed. A maintainer reading the history also
needs to know which failure the change prevents or which constraint it
preserves. Keep that reason in the commit itself, alongside the existing
[DCO sign-off](2026_10_24_implemented_dco_signoff.md).

## Decisions

- Keep the short imperative subject and optional scope. A subject such as
  `store: prevent expired keys from reappearing after restart` states the
  intended outcome in one line. Use the task or design as evidence.
- Recommend [Commit With Why](https://github.com/bootjp/commit-with-why)
  to contributors. Direct agents to use it in manual mode so staged files
  stay local. Check the staged paths, reason and sign-off before committing.
- A contributor must still certify every commit under the
  [existing policy](../../CONTRIBUTING.md#developer-certificate-of-origin).
  Document the native Git option for contributors without a compatible CLI.
  Leave Git configuration, hooks and the DCO check unchanged.

## Verification

Check the documented commands against an isolated Git repository. Verify
that a preview leaves the index and HEAD unchanged and that the commit
contains the reviewed reason and one sign-off matching the author.
