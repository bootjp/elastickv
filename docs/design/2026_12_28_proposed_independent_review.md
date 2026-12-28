# Independent review of a proposed change

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Problem

A patch, its tests and its explanation can all assume the same incorrect
behavior. A reviewer reading them in that order can miss a caller that
violates the assumption or a test that passes after the behavior breaks.
Reviewers need a way to find and reproduce these cases even when a hosted
review service is unavailable.

## Decisions

- Publish a portable review procedure in `docs/agents/independent-review.md`
  and link it from `CONTRIBUTING.md`. Document a locally installed
  `independent-review` skill as an optional shortcut. The procedure must
  also work with Git and independent reviewers alone.
- Pin the base and head commits. Compare their merge base to the head.
  Read the relevant contract and callers at those revisions. Keep the
  author's reasoning, prior findings and later fixes out of the first pass.
- Assign three independent questions. Which caller can observe a changed
  contract? What happens after an interruption or retry? Which incorrect
  outcome would the tests still accept? Each reviewer names the paths
  examined, any gaps and the evidence for each finding.
- A verifier tries to disprove each finding against both revisions. Link
  every confirmed regression to a changed line, a reachable trigger, its
  consequence and a test or trace. Combine duplicate causes only after
  checking the evidence. Keep unresolved hypotheses and incomplete
  coverage visible. A single reproducible finding is sufficient.
- Report results against the reviewed head. Recheck the head before using
  the result. Keep publication separate from local review.

## Scope

The guide supplements the existing standards, specification review and
five self-review passes. It does not change approval labels, branch
protection, CI, Git hooks or the server. A local installation owns the
helper and its tests. The repository guide must avoid private paths and
service-specific credentials.

## Verification

Exercise an earlier change and its fix with the answer withheld. Compare
the reported trigger to a regression test. Review a documentation-only
change as a control. Check that wrong line numbers, stale revisions and
missing reports cannot produce a clean result. Record omissions and
false alarms alongside confirmed findings.
