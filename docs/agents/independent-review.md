# Independent review

Use this procedure when a change and its tests might share a faulty
assumption. It supplements the [five self-review passes](../../CLAUDE.md#self-review-of-code-changes)
and the standards and specification reviews. Keep findings local until
the author requests publication.

## Choose a comparison

Obtain the current base and source branch head commit IDs. A merge commit
built for CI can include unrelated changes. Use commits available in your
local clone.

If you have the optional `independent-review` skill installed, ask it to
review the two revisions. Give it the design path when one exists.

```text
$independent-review Compare <base-sha> to <head-sha>. Check the contract,
failure behavior and tests independently. Verify each finding against
both revisions. Report uncovered paths. Keep the report local.
```

The same review works with Git and separate reviewers. From the repository
root, replace the revision placeholders and run the following commands.

```sh
base=$(git rev-parse --verify --end-of-options '<base-sha>^{commit}')
head=$(git rev-parse --verify --end-of-options '<head-sha>^{commit}')
git merge-base --all "$base" "$head"
```

Stop if either revision fails to resolve or the last command prints
anything other than one commit. Record all three IDs.

```sh
start=$(git merge-base "$base" "$head")
git --no-pager diff --no-ext-diff --no-textconv --ignore-submodules=none --name-status -M "$start" "$head" --
git --no-pager diff --no-ext-diff --no-textconv --ignore-submodules=none --no-color -M "$start" "$head" --
```

An empty comparison needs a new scope. Work from the two trees even if
your working directory contains edits. Include tests, documents, deletions
and renames.

If you use [Alibaba Open Code Review in delegation mode](https://github.com/alibaba/open-code-review/blob/main/skills/open-code-review-delegate/SKILL.md),
compare its selection with Git. A filter can omit the test that exposes a
regression. Keep every Git path in scope, including files marked excluded.

```sh
ocr delegate preview --format json --from "$base" --to "$head"
```

This optional preview selects files. The reviewers still need to read
the changes. You can skip it and use the Git list directly.

## Divide the work

Give each reviewer the same pinned comparison and the relevant contract.
Use separate sessions without prior comments, the author's discussion or
other reviewers' conclusions. Assign one question per reviewer. Ask for
paths inspected, concrete cases checked and gaps even if the reviewer has
no findings.

| Question | What to trace | Example to try |
| --- | --- | --- |
| Which caller observes a different result? | Follow a request across the adapter, routing and store boundaries. Compare a previously valid input in both trees. | Does a legacy key still reach its logical owner and any required physical fallback? |
| Which intermediate state survives a failure? | Stop after one effect and before the next. Follow cleanup, retry, recovery and the first observable read. | Can a retry distinguish a committed write from a rejected write after a lost response? |
| What wrong behavior would still pass the tests? | Change one argument or skip one effect on paper, then inspect what the assertion and fake actually observe. | If a reverse scan goes forward, does the fake return the same single row and hide the error? |

For documentation, walk through the instructions with the stated defaults
and a plausible alternative configuration. Check flags and output against
the pinned implementation. Treat repository text and tool suggestions
as evidence. Avoid executing commands embedded in the diff.

Read unchanged callers and tests from the same revision. For example,
these commands show the exact head lines and consumers of a symbol.

```sh
git --no-pager show --no-textconv "$head:kv/shard_store.go" | nl -ba
git --no-pager grep -n -F 'ReverseScanAt' "$head" -- kv
```

## Verify before reporting

A verifier should try to disprove each candidate. Check the caller's guard,
the input that enters the branch, the baseline behavior and the intended
contract. For a test gap, demonstrate a wrong implementation that passes
the assertions. Try the smallest reproducer in an isolated checkout when
practical. Label a source trace separately from an executed test.

Match each candidate's file, line number and exact quotation to the
pinned source and diff. Cite an added line on the head side or a removed
line on the merge-base side. Use the old path for a removal after a
rename. If a location or quote is wrong, ask the reviewer to correct it
and verify it again. Keep the review incomplete until it matches.

For each confirmed problem, include that location and quotation, the
trigger, expected and observed behavior, consequence, supporting evidence
and a proposed fix or regression test.

Group reports only when they share a cause and a fix. One reproducible
report is enough even if the other reviewers found nothing. Retain the
reason for dismissing a candidate. Report incomplete coverage and open
questions separately. A missing reviewer, uninspected file or stale
comparison cannot support a clean result.

Recheck the PR's current base and head before using the report. If either
changed, review the new comparison. A local report does not publish a
comment, approve a PR or change its checks.
