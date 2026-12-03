# Dedicated-Host CAS Benchmark

Author: bootjp

This is an experimental measurement harness for the single-key MVCC CAS
proposal, not a new production API or permission to enable CAS by default.
The normal server does not import or register `internal/casbenchmark`.

## Build And Isolation

Build `cmd/casbench` from a recorded, clean commit. Generate an explicit Go
overlay with `casbench overlay --root /checkout --output /new/overlay`, then
build the ordinary server with `go build -overlay /new/overlay/overlay.json .`.
Retain the source commit, build flags, binary SHA-256 and overlay `sha256.json`.
The overlay refuses missing or ambiguous AST anchors and never edits source.

The revised server's `--versionCAS` startup installs adaptive-precheck. Meter
results explicitly record `cas_mode: adaptive-precheck-key-admission-follower-batch` and count local hint
reads and fenced confirmation reads separately from applied predicates and
data submissions. In an overlay build only,
`ELASTICKV_CAS_BENCH_APPLY_ONLY=1` omits that startup check and records
`cas_mode: apply-only`, retaining the original diagnostic variant. This
environment variable has no effect on ordinary production builds. Preserve
both failed apply-only histories and every revised run. Do not combine variants
or use a short fixed-rate diagnostic as an adoption result. All gates below
remain unchanged.

The revised meters also record each window's UTC start and count CAS predicate
verdicts inside the FSM, independently of whether the client-side proposal
callback survived its deadline. Local hint outcomes are separate counters.
Callback success/mismatch totals alone undercount applied outcomes after a
timeout; neither set of counters resolves an unknown client operation.

Use three disposable Linux voters on different physical hosts and a fourth
load-generator host. Keep mTLS, synchronous Pebble persistence, the sharded
coordinator, capability fanout, policy/session admission and normal HLC lease
renewal enabled. Restrict network access to this experiment. The additional
RPCs accept only the `bench1535/` namespace and bounded values/seed batches.
They require receiver-owned protected Data admission through completion.
They are not an administrative control surface for a shared cluster.

`casbench pki --addresses IP1:50051,IP2:50051,IP3:50051 --remote-root /ops
--output /new/pki` creates fresh identities and private artifacts. Keep private
keys, admin/startup credentials and source backups out of published evidence.
Only signed public baseline/activation artifacts may be collected publicly.
Follow the existing offline bootstrap procedure without editing observations,
selecting a maximum cut or bypassing rejected pending state.

An optional `ELASTICKV_CAS_BENCH_PREPARE=1` overlay-only mode suppresses HLC
background renewal and shutdown handoff solely while constructing a disposable
legacy source fixture. This is not a production quiesce protocol. A real
committed data operation is required to align native and FSM durable cuts.
The meter refuses to begin any measurement in this mode. All measured nodes
must restart without it after strict inspect/prepare/resume/attest/certify.

## Workload And Evidence

Run on the separate load VM, using a fixed leader:

```sh
casbench campaign --endpoint IP2:50051 \
  --voters IP1:50051,IP2:50051,IP3:50051 --tls-dir /private/client \
  --cell primary --output /new/results-primary
casbench campaign --endpoint IP2:50051 \
  --voters IP1:50051,IP2:50051,IP3:50051 --tls-dir /private/client \
  --cell hot --output /new/results-hot
```

Defaults are 30-second warmups, 120-second measurements, ten alternating
matched pairs, eight workers, 1 KiB values and a one-second scheduled-arrival
deadline. Primary keys are uniform over 65,536 disjoint worker partitions.
Hot-key requests use four total attempts and deterministic uniform full jitter
over 0-1, 0-2 and 0-4 ms. Both arms update cached tokens from confirmations;
rejected tokens are refreshed only through counted reads. The control executes
one fenced read and 1PC in a single server handler with the original read
timestamp and voucher. Its read pin remains held until submission completes.

Control calibration includes the same warmup, doubles from 16/s, then bisects within 5%; decision windows
use the frozen 80% rate. Primary calibration requires 99% on-time successes;
contention calibration uses definitive on-time outcomes. These 99% criteria
are separate from the decision's zero-unknown gate:
an indeterminate calibration attempt is not an on-time success or definitive
outcome, but does not invalidate a trial whose other 99% meet the criterion.
Unrecognized outcomes never count as definitive. Calibration
windows remain diagnostic, including unknown outcomes. Each calibration trial
uses a new namespace after receiver work drains. The measured pairs use a new
namespace, so indeterminate calibration writes cannot become decision tokens.
Unknown measured writes stop the campaign; they are never retried as absent.
An overloaded calibration warmup also requires a fresh namespace before its
120-second diagnostic window. No indeterminate warmup head is silently reused.
Rates, arm order and trace seeds are written before either measured arm runs.

Raw JSONL includes every scheduled operation, queue expiry/overflow, attempts,
expected/new timestamps as decimal strings, RPC status and refresh calls.
Histories and summaries are saved before remote end-meter collection. All
reachable meter windows are ended even when another node is unavailable;
partial meters carry a separate error artifact and fail the campaign, never
silently becoming zero counters or an accepted decision result.
Bookended server counters include method-level RPCs, wire payload bytes,
ReadIndex/leader verification, timestamps, proposals/entries and typed apply
verdicts. Data counters distinguish benchmark keys from background traffic.
CPU and allocation deltas include all activity in the same wall-clock window;
they are not a request-causal trace. Pebble WAL sync counters count successful
VFS persistence calls, not physical device flushes; gRPC wire counters are not
TLS/IP byte totals. Collect OS/network/host-capacity evidence separately.

The driver checks stable term/configuration/leader, drained unary handlers and
applied progress and absence of an uncommitted log tail between windows. Every
voter must also report the same committed prefix: a locally idle follower can
still be behind the leader. Divergent sampled positions reset the existing
two-sample stability check within the unchanged setup timeout; there is no
fixed cooldown or change to offered rates or client deadlines. Earlier results
used only the local check and remain recorded with that limitation.
It validates the predecessor chain of every
acknowledged update and reads final values/versions outside measurement.
It reports success p50/p95/p99 separately from all-outcome latency, goodput,
unknowns, exhausted retries, unsent work and deadline misses. Short or fixed-rate
parameters are diagnostic and cannot pass the decision gate.

`result.json` evaluates the numeric primary or hot decision cell only. Even a
passing cell is not full adoption evidence: both cells, the ordinary flag-off
comparison, acquisition-inclusive and retained-handle diagnostics, the remaining
design matrix, correctness checks and final-HEAD review/CI are independent
requirements. Insufficient samples or failed/inconclusive intervals defer
adoption. Do not relax the design thresholds to promote a result.

## Teardown

Record every temporary VM's ID, name and physical placement before provisioning.
Install a bounded cleanup watchdog. Collect histories, counters, public
configuration, logs and checksums before deleting only those recorded VMs.
Verify cluster inventory and deletion tasks, then remove the watchdog and
ephemeral private keys. Never run this workload on production voters.
