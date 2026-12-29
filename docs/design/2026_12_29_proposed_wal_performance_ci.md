# Detect retained WAL performance regressions in CI

A small write can trigger verification of a large retained log. An empty log or
a throughput-only test misses this cost. Compare the merged tree with its base
on pull requests to main and compare main with its previous tip after each push.
Allow manual comparisons against a supplied baseline commit.

## Measurements

Use one hosted runner, one Go installation and two Go execution threads.
Build both test binaries before measuring. Alternate the order of the two
binaries for five paired rounds of one-second Go benchmarks. Measure full
and resumed saves over 42 MiB of history, uncommitted WAL verification and
verified read publication. Separately require a read to finish while a
journal save is deliberately blocked. These isolate storage and scheduling
costs. Protocol latency and production traffic mix require separate observation.

## Failure criteria

Require every workload and every round. Fail when both the median comparison
and at least four paired comparisons exceed the following thresholds.

| Metric | Relative increase | Minimum absolute increase |
|---|---:|---:|
| Time per operation | 35% | 10 ns |
| Bytes allocated per operation | 25% | 64 bytes |
| Allocations per operation | 25% | 2 |

Both thresholds must be exceeded. These initial budgets target large regressions
while limiting sensitivity to shared runner noise. Review the raw results before
changing budgets or benchmark inputs. A missing workload requires an explicit
baseline transition. Archive raw samples, commit IDs, Go version and comparison
for 30 days. Use read-only repository permissions.

## Validation and rollout

Run the same revision on both sides, exercise synthetic regressions, noise and
missing measurements, and inspect the first pull request run. A failed check
reports the regression. Enforcing a required check or blocking downstream
deployments is a separate policy decision. No runtime, WAL format or data
changes are involved.

## Revision: client latency is the merge signal

Use public APIs to measure the behavior users observe. Move the storage
microbenchmarks above to an independent post-merge and manual diagnostic
workflow. A fresh standalone server does not use the migrated recovery
profile. Replaying the pre-fix version through this API workload did not
detect that specific regression, so preserve automatic storage coverage. Do not require
knowledge of a storage layout or a particular implementation in the merge job.

Build the baseline and candidate server with the same Go installation.
Run each on loopback, one at a time with a fresh single-node directory.
Two independent clients mix writes with verified reads on persistent
connections (Redis SET/GET and DynamoDB PutItem/consistent GetItem).
Warm each key set before collecting 500 samples per operation per round.
Alternate the order for five pairs. Record request latencies and report
p50, p95 and p99 per API. Treat startup, timeout, missing results and wrong
values as failures. Fail a percentile if the median and at least four pairs
regress by over 35% and more than the absolute noise budget (1 ms for p50
and p95, 3 ms for p99). These initial budgets need calibration on hosted CI.
The test exercises local client latency under mixed load, not sustained
saturation, multi-node replication, or long-lived production datasets.

## Accumulated history

Run the same public workload again after 4,096 acknowledged 4 KiB Redis
writes to distinct keys on each trial server. Check both ends of the seed
range. Keep setup outside measured intervals. Report and gate fresh and
populated results independently so one workload cannot mask the other.
The payload is 16 MiB before encoding. Automatic compaction can vary the
actual retained log. This client test makes no assumption about its size.
