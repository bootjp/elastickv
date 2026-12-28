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
