# Performance checks for pull requests

Each GitHub Actions measurement compares the PR test merge commit with its
first parent on the same runner. The PR event must supply both parents exactly.
For a merge queue run, the job checks the event's base and merge-group
head. The API job also checks the build revisions and binds its verdict to
the current workflow SHA, run ID and attempt.

| Check | Measures |
| --- | --- |
| `API latency (3-node) measurement` | `PutItem`, consistent `GetItem` and `SMEMBERS` through both a leader and a follower |
| `Retained WAL performance` | WAL publication, append and readback cost on matched histories, including the 42 MiB, 130,000-record, multi-segment journal |

## API workload

Each of five pairs starts fresh from empty disk but uses the same bootstrap
configuration and logical fixture. The fixture writes 1,152 Redis values of
64 KiB to retain at least two WAL segments on each voter, plus the DynamoDB
and Redis read fixtures. The driver verifies three-voter membership and
leader agreement, uses the same endpoint roles, and alternates build order.
The driver starts the servers in a network-disabled container, with private
disk storage and an unprivileged server user. The two builds receive
the same limits. GitHub-hosted jobs give each comparison its own runner.

A healthy phase and a phase with one follower stopped each offer 25 requests
per second for each API and endpoint role. The six streams start at evenly
spaced offsets within the 40 ms interval, and each stream must complete 600
requests, with no client retries. The driver checks that the leader and Raft
terms are stable across each phase. After timing, it reads back every successful
`PutItem`. The driver then restarts the stopped voter on its original disk,
checks apply progress and reads back both degraded write streams through it.
This is a quorum-degraded workload. Leader-loss and partition
coverage remain in the hosted Jepsen suites.

The API comparison measures request time and time from the scheduled arrival,
including backlog. A p95 or p99 row fails when at least four of five paired
comparisons exceed both 50% and the absolute floor of 10 ms for p95 or
20 ms for p99. Four breaches require at least two in each build order.
The artifact records each round percentile and the median of those percentiles
for each build. A timeout, readback error, incomplete stream, missing WAL
fixture, startup failure or incomplete result fails the job.

The API profile uses the default three-node server layout. The separate
retained WAL job exercises the provisioned journal readback path implicated
in #1802, which the default API fixture does not activate. It checks
`ms/readback`, total time and allocation metrics on matched segment counts.
The WAL job compiles both servers' test binaries with the baseline's
in-package test files and shared test helpers. Candidate production sources
still build from the candidate checkout. The test binaries run in separate
network-disabled containers with disk-backed temporary storage. The artifact
records the hashes of the fixture sources and both binaries.

## Inspect a result

- Download the `api-latency-gate-<test-merge-sha>-<attempt>` artifact.
  Start with `results/summary.md` and compare `results/run.json` to the run.
  Each pair lists the leader, follower, physical segments and run
  configuration in `fixture.json`. API samples are in nanoseconds under
  `healthy.json` and `one_follower_down.json`. Use the matching node logs
  and Prometheus snapshots to inspect Raft read index, apply waits and
  storage phases. Compare the build information in the artifact when
  testing toolchain or dependency changes.
- Download `wal-performance-<test-merge-sha>-<attempt>` for the WAL job.
  Its summary includes time, allocations and multi-segment readback time.
  The raw outputs include the verified-read test while WAL Save is blocked.
- Build the Go driver with `go build ./cmd/perfcheck`. Use
  `perfcheck measure --profile api -help` to replay with two locally built
  server binaries and a new output directory. `--seconds` increases the
  number of requests at the same offered rate. `--healthy-only` is
  available for local diagnosis. Run the default profile for a gate
  comparison. The standalone API check, the three-node profiles, the
  retained WAL comparison and the PR diagnosis use this driver.
  For `run` and `diagnose`, omitted output and scratch paths go into a
  temporary run directory. Standalone `measure` uses the invoking user.

## Prepare the API-only merge requirement

1. Merge the reviewed measurement and publisher code before enabling the
   requirement. The API job then builds the driver from the base checkout.
   Bootstrap runs on a base without the Go harness cannot produce an approval.
   WAL, gRPC and scheduled Jepsen remain advisory. The gRPC workflow completes
   independently of the API measurement and its approval.
2. Register a dedicated private GitHub App with repository commit statuses
   write access and install it on the permitted repository only. Configure
   the `api-latency-publisher` environment with deployment restricted to the
   `main` branch and store the App private key there as
   `API_LATENCY_APP_PRIVATE_KEY`. Set the repository variable
   `API_LATENCY_APP_CLIENT_ID` after protecting the environment.
3. The default-branch publisher checks the newest run and attempt, live `main`,
   both merge parents, approved workflow, measurement step and artifact. It
   posts the `API latency (3-node)` commit status on the current PR head,
   the second parent of the tested merge. A new PR head requires a new
   status, and an outdated base is blocked by the strict rule. For a rerun
   on the same PR head,
   the publisher reconciles to pending when it observes the current run in
   progress, then to success or failure when it finishes. Delivery of those
   workflow-run events is asynchronous.
4. In an isolated repository, check that missing, skipped, canceled, stale and
   wrong-publisher results block an actual merge. Check that a valid current
   result permits a merge and that updating the PR creates a fresh requirement.
   Verify the published status belongs to the dedicated App before enabling it.
   Read the status on the exact PR head with `gh api repos/OWNER/REPO/commits/HEAD/status`.
5. After approval, add only `API latency (3-node)` with the dedicated App's
   numeric integration ID and require an up-to-date base. Keep the existing
   checks. Treat changes to the API measurement, validator, publisher and its
   environment as changes to merge policy. The publisher handles pull-request
   attempts. Test merge-queue support separately before requiring the status
   on a merge queue.

[GitHub required status checks](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks)

## Public gRPC shadow check

`gRPC latency (3-node)` runs on a separate runner so the HTTP and Redis
load stays unchanged. It measures `RawGet`, `RawPut`, `RawScanAt`, `Get`,
`Put` and `Scan` against both the leader and a live follower, before and
during the loss of the third voter. `TransactionalKV.Put` measures a
single-key mutation. The deployed `PreWrite`, `Commit` and `Rollback`
handlers return unimplemented.

The same Go client binary measures both servers. Each stream offers 300
requests at 80 ms intervals, with staggered starts across streams. The
driver keeps one write in flight across the cluster. Queuing for that slot
counts toward scheduled latency. Mixed-load controls returned proven
noncommits for follower `Put` on identical builds, so transactional `Put`
runs in a separate wave. The scan workload verifies 64 ordered rows
and 16 KiB of values. Before timing, it checks the complete fixture and its
page boundaries. Both write streams use unique keys and verify every
acknowledged write. A typed `PROVEN_NONCOMMIT` response to transactional
`Put` is counted separately and its key must remain absent. No request
is retried. Success latency uses successful responses and requires at least
one successful baseline request per stream and round. A baseline noncommit
rate over 1% is reported as a warning. A candidate increase of at least
0.5 percentage points and over 50% in two pairs fails the outcome comparison.
Unavailable, ambiguous and other failed requests invalidate the measurement. The gate
also checks the Raft term before and after each phase and apply progress
after restarting the stopped voter.

The PR artifact is `grpc-latency-gate-<test-merge-sha>-<attempt>`. It contains
wire and scheduled times, response bytes, per-node logs and metrics, the
comparison table, and the hashes of both servers and the client. The job
checks the verdict against the run and attempt, the tested revisions, the
profile and the regression rows. A p95 or p99 regression requires two
candidate breaches and zero baseline breaches using the same relative
and absolute thresholds in the opposite direction. The artifact retains
the round percentiles for each comparison.

## Diagnose a gRPC regression

`gRPC latency diagnosis` compares the latest `main` with its eighth
first-parent ancestor on its daily schedule. To investigate a known
interval, dispatch it from GitHub Actions with full `baseline` and
`candidate` SHAs on `main`'s first-parent history. The job accepts up to 32
first-parent transitions and measures 48 seconds per phase.

When the comparison detects a regression, the job looks up the merged PRs
for the first-parent commits and searches their boundaries against the
original baseline. It selects a reproducible latency or outcome row and keeps the
same API, endpoint, phase and metric throughout the search. Contiguous
rebase-merge commits are grouped at the PR's last commit when GitHub
identifies that boundary. After narrowing the interval, the job compares the
two adjacent boundaries directly and reports the PR only when GitHub
associates it and that comparison reproduces the signal. Other failing rows
in the original comparison are listed separately.

Download `grpc-latency-diagnosis-<run-id>-<attempt>` for the raw comparisons,
the PR-to-commit map and `diagnosis.json`. Build failures, missing samples,
stale evidence and an inconclusive adjacent comparison do not produce a
confirmed PR attribution. A cumulative regression can cross the original
threshold without a single adjacent PR crossing it.
