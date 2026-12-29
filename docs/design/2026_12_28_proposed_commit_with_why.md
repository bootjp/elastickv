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
  to contributors. Have agents use a provider to suggest a reason and
  cite its source. A reviewer can then check whether the design actually
  explains the change. Before authorizing transmission, inspect the diff
  with the tool's options and read the full staged documents. A rename
  summary can hide file contents that the tool sends even during previews.
- Our design usually lands before the implementation. In that case the
  provider cannot cite the earlier commit. The agent should use the
  approved design, task or failing test to supply the reason at the prompt.
- A contributor must still certify every commit under the
  [existing policy](../../CONTRIBUTING.md#developer-certificate-of-origin).
  Document the native Git option for contributors without a compatible CLI.
  Leave Git configuration, hooks and the DCO check unchanged.

## Verification

Exercise both a staged design and a design committed separately. With
local stubs, check that only the intended provider gets each agent's
request. If an exact quote contradicts the suggested reason, correct
the reason or cancel and verify that the false claim was never committed.

- Capture the request locally. Compare the documented diff and full
  staged documents with the captured input. Include a rename, a file
  with whitespace in its name, a matching reference outside the design
  directory and a worktree-only edit outside the diff.
- Restage at the send prompt, decline and restart. Check that only the
  fresh run sends a request and that it contains the reviewed version.
- With no sign-off default, check that the preview shows the reviewed
  subject and one matching sign-off without changing the index or HEAD.
- Starting from an existing commit, cancel at the final prompt. The documented
  command sequence must return nonzero, keep HEAD and the staged content
  unchanged and omit the previous commit. Repeat with a rejecting hook.
- Partially stage a tracked file. Exercise both the tool and the native
  Git fallback. Check that the new commit matches the saved index tree,
  the other edit remains unstaged, and the reviewed subject and one
  author-matching sign-off appear in the new commit.
- In a disposable repository, follow the README, agent and native Git
  instructions separately with only a source file staged. Have a successful
  pre-commit hook stage the remaining hunk. Check that HEAD advances but
  the tree comparison fails and the final `git show` does not run.
- Repeat with a commit-msg hook that changes only the subject, then one
  that changes only the sign-off email. Check that the final review catches
  each mismatch even though the tree and trailer count still match.
