# Dedicated-Host CAS Measurement, 2026-12-02

Author: bootjp

**Decision: defer adoption.** The completed primary cell fails the predeclared
successful-update p99 criterion. This is not permission to enable the feature
or merge the implementation. Correctness evidence and a performance decision
are separate gates. The original apply-only hot-key campaign stopped on unknown
writes. The later adaptive source passes its complete hot-key cell, but still
fails primary. Both results are retained separately below.
The later combined follower-batching/storage trial stops in its first control
warmup, before a paired result; the short diagnostic is not an adoption result.

## Provenance And Conditions

The measured source is `46cc33fd58bbf516f943b68c056b26a960d7ba7c`.
Both binaries report Go 1.27.4, Linux/amd64, CGO disabled, and a clean source
revision. The server uses the explicit, hashed benchmark build overlay; the
ordinary production executable does not register its additional handlers.

| Artifact | SHA-256 |
| --- | --- |
| Server | `235aa581e906775f439177a253ed1b1b48e2cb8308621dfbebe71471c3c3d37a` |
| Driver | `1f5468c48dbe6844c15d46efd9dfc782ada08a0bd25e82ac1708eac184ab857c` |
| Offline validator | `b7132733fcafff14bae6b88fbd6d11a2dee603f1c6606c226ab053da11f6396b` |
| Primary raw archive | `49a5465b51dc373ec66eef03aadf10191e4a4fcff0ddb523b95ae36fcda7ac44` |
| Primary offline validation | `ccffec9b8bce28af9d82ddf77dee3fa1340cca8e554a4ea817e047f552edda08` |
| Combined campaign raw archive | `f91c200f8f7fb789fb9751e7c1ab1ca66dcf1fa4dfb4620cfa6ed08c85b0f36f` |
| Hot-key completed-prefix validation | `c36605f451fef2645b94ec55d8e3dcaf3da4290324083f6da9db958914b10185` |

Three disposable voters run on separate Proxmox hosts; the load generator is
on a fourth host. These hypervisors are shared, not exclusive bare metal.
Voters have four vCPUs and 8 GiB RAM; the driver has four vCPUs and 4 GiB.
All use Ubuntu 24.04 and local-lvm disks. The leader is fixed at voter n1.
Production voters at 192.168.0.210-214 are not used.

The measured configuration keeps mTLS, protected Data admission, synchronous
FSM persistence, production HLC renewal and the normal 100,000-entry snapshot
threshold. It enables the existing `ELASTICKV_PEBBLE_SST_INGEST_SNAPSHOT=true`
option and sets `GOMEMLIMIT=4GiB` on each voter. This soft Go heap target does
not bound total RSS or Pebble's manually allocated cache. These settings are
conditions of this result, not evidence about the default configuration.

The value is 1 KiB with deterministic identifiers and zero padding. Its low
entropy strongly benefits snapshot compression; do not generalize the result
to encrypted or high-entropy values. Eight workers use identical seeded input
traces and payloads across each pair. Every arm has a 30-second warmup,
120-second measurement, and one-second deadline from scheduled arrival,
including queue time. The control is the single-handler fenced 1PC path.

Private raw artifacts are retained under
`.cache/cas1535-host-20261202/`; they include JSONL histories, counters,
frozen plans, configurations, build metadata, logs and SHA-256 manifests.
This document publishes the bounded interpretation rather than private keys
or bootstrap credentials. See the [reproduction guide](../design/2026_12_02_single_key_mvcc_cas_host_benchmark.md).

## Primary Cell

Control calibration brackets 140 passing and 144 failing updates/s. The frozen
offered rate is 112/s, 80% of the passing rate. Calibration unknowns remain
diagnostic and are not counted as on-time definitive results. Each failed
calibration namespace is drained and replaced before the decision namespace.

All ten alternating pairs completed. Each measured arm acknowledged 13,440
updates; every warmup acknowledged 3,360. Unknowns, deadline misses and unsent
operations are zero in every decision window. The offline validator reconciles
all 40 warmup/measurement windows, 336,000 acknowledged updates, every paired
input trace, and the final values and versions of all 65,536 keys.

| Pair | Control successful p99, ms | CAS successful p99, ms |
| --- | ---: | ---: |
| 0 | 213.076197 | 38.604084 |
| 1 | 145.116002 | 17.319079 |
| 2 | 18.373640 | 16.383559 |
| 3 | 23.881459 | 22.697627 |
| 4 | 41.104333 | 15.911037 |
| 5 | 194.584672 | 15.871613 |
| 6 | 22.859494 | 37.389511 |
| 7 | 19.462671 | 38.500591 |
| 8 | 140.981056 | 15.817969 |
| 9 | 193.725615 | 20.925221 |

The median paired CAS/control p99 ratio is 0.284132. Its predeclared second-to-
ninth-order interval is [0.108015, 1.635623]. The upper endpoint exceeds 0.90:
**the primary performance criterion fails**, despite the lower median.
The successful-goodput ratio is exactly 1 in all pairs and satisfies its
0.95 lower-bound criterion. No slow pair is removed or relabeled.

The table below aggregates each arm's ten measured windows and divides by
134,400 successful updates. It does not include calibration or warmup.

| Meter per successful update | Control | CAS |
| --- | ---: | ---: |
| Client mutation RPCs | 1.000260 | 1.000499 |
| Data submission attempts | 1.000260 | 1.000499 |
| Leader ReadIndex calls | 1.002909 | 0.001496 |
| Fenced HLC next calls | 1.000260 | 2.000997 |
| Leader data apply entries | 1.000260 | 1.000499 |
| Leader auxiliary mutation records | 1.000260 | 1.000499 |
| Fleet process CPU, microseconds | 12,566.700 | 10,623.897 |
| Fleet allocated bytes | 1,657,778.309 | 1,445,550.054 |

Both designs already use one external mutation RPC and one data proposal per
attempt. CAS removes the control's comparison ReadIndex, not a data proposal.
Decoded mutation records are not committed effects: certified rejected entries
remain in those counts. Fleet CPU/allocations include three replicas,
background work and meter bookends. They are not request-causal traces and do
not identify the cause of individual tail spikes. Successful VFS WAL syncs are
not counts of physical device flushes. The counters cannot override the failed
latency interval.

## Diagnostic Failures And Limits

Earlier runs are retained, not replaced by this configuration:

- The 4 GiB/default-snapshot run overloaded during calibration.
- An 8 GiB/default-snapshot campaign completed four pairs, then stopped on 251
  unknowns in a subsequent control warmup. Its completed prefix is not a pass.
- Without `GOMEMLIMIT`, the SST calibration OOM-killed voter n2: the kernel
  recorded about 7.8 GiB anonymous RSS in an 8 GiB VM with about 13 GiB disk
  space still free. This is memory exhaustion, not evidence of a full disk.
- Short snapshot/no-snapshot diagnostics have fewer than ten pairs and cannot
  establish adoption. Changing leader placement between some diagnostics also
  prevents a matched causal claim about snapshot implementation alone.
- The earlier driver lost one failed window when remote end-meter collection
  failed. Revision `46cc33fd58` persists history first and records unavailable
  meters explicitly. No missing history is reconstructed as a pass.

Even passing both numeric cells would leave independent requirements: the
ordinary flag-off comparison, acquisition-inclusive and retained-handle runs,
the remaining value/worker matrix, synchronized contender trials, follower
ingress, secondary-lock fixtures, first activation, and post-last-push review
and CI. No threshold, checker budget or deadline is relaxed here.

## Hot-Key Cell

Control calibration brackets 152 passing and 156 failing logical requests/s.
The frozen offered rate is 121/s. A passing calibration means 99% on-time
definitive outcomes, including exhausted certified retries, not 99% successful
updates. The first control warmup and measurement complete with zero unknowns,
deadline misses or unsent requests. The 120-second control measurement has
7,489 successful updates and 7,031 exhausted logical requests out of 14,520.

The first CAS warmup then fails the zero-unknown gate. The campaign stops
without a CAS measurement or `result.json`; it never retries unknown writes
as if they were absent. These are failed warmup diagnostics, not a matched
performance comparison or an accepted final-value proof.

| First 30-second warmup, 3,630 logical requests | Control | CAS |
| --- | ---: | ---: |
| Successful updates | 1,647 | 558 |
| Exhausted certified retries | 1,983 | 83 |
| Unknown writes | 0 | 2,184 |
| Refresh errors | 0 | 679 |
| Queue-expired requests | 0 | 126 |
| Deadline misses | 0 | 2,989 |
| Client mutation RPC attempts | 11,896 | 5,472 |
| Client refresh reads | 6,183 | 2,646 |
| Leader data submission attempts | 4,270 | 4,979 |
| Leader decoded data apply entries | 4,270 | 4,953 |
| Leader successful Pebble WAL sync calls | 1,647 | 4,954 |

The control can refuse a changed version before proposal, whereas apply-only
CAS proposes its comparison and durably records indexed mismatch progress.
This table demonstrates the additional persistence work in the failed CAS
window. It does not establish the complete cause of its timeouts: queueing,
shared-host I/O and competing background work were not separately randomized.
Client attempts, submitted entries, decoded records and acknowledgements are
different populations, particularly after unknown responses; do not reconcile
them as one successful-update chain or call every decoded mutation an effect.
The captured bookends report no in-flight handlers, but that cannot resolve
which unknown requests committed.

All voters are still running at collection. No new OOM or leader change is
recorded in the failed interval. The earlier n2 OOM belongs to the no-heap-limit
experiment, not this failure. The offline validator verifies only the two
completed control windows and their 9,136 acknowledged updates; it explicitly
reports `complete_campaign=false`, `final_heads_verified=false` and
`decision_eligible=false`. Ten matched hot-key pairs and a final-value proof
were not obtained.

## Integration And Teardown

The independent CI bootstrap repair [#1593](https://github.com/bootjp/elastickv/pull/1593)
and runtime-owned TLS credential repair [#1594](https://github.com/bootjp/elastickv/pull/1594)
were merged only after reviews requested after their final pushes and all CI
passed. The unsigned, identical-tree predecessor #1592 was closed as a
duplicate without rewriting its history. CAS merge `5bcb50897245c2720338bb44ba5e80af4080fc1e`
integrates those changes. Relative to measured source `46cc33fd58`, that merge
changes only the three Jepsen workflows and `scripts/install-leiningen.sh`:
Go source, protobufs, `go.mod` and `go.sum` are identical. Measurement provenance
remains `46cc33fd58`, not a claim that a later commit was physically deployed.

The first publication integration exposed an obsolete installer fixture in the
rest CI shard. The follow-up [#1595](https://github.com/bootjp/elastickv/pull/1595)
restores a fixed SHA-256 check for the launcher itself, keeps the verified JAR
cache protocol, and tests both artifacts in isolated temporary directories.
The four tests cover changed launchers, corrupt downloaded/cached JARs, verified
cache reuse and repair without executing fixture payloads. A real isolated
cold install verifies both official digests and reports Leiningen 2.13.1.
All three workflow callers were audited; no test workload, deadline, assertion
or checker budget changed. The independent PR passed its post-final-push
reviews and CI before merge. These subsequent installer/test/document changes
do not change the Go/protobuf/module measurement inputs.

The [300-second CAS/ZSet stress on `a25a245bd1`](https://github.com/bootjp/elastickv/actions/runs/46776453061)
passed both workloads. It precedes the installer-fixture follow-up and cannot
substitute for review and CI on the final publication push. Neither hosted
stress nor the dedicated-host completed prefix overrides the failed adoption
conditions above.

The four temporary VMs (9811-9814) of this original campaign were deleted after raw artifact checksum
verification and server shutdown. At 2026-12-02 00:05:45 UTC the verifier
confirmed all four absent from cluster inventory and local-lvm content, and
all eight stop/destroy tasks stopped with `exitstatus=OK`. The cleanup watchdog
and its transient units were removed by 00:07:09 UTC. Ephemeral SSH keys,
per-node TLS private keys and startup/admin credentials were deleted locally;
the public bootstrap archive remains available. No production VM was deleted.
Receipts are retained in `.cache/cas1535-host-20261202/cleanup/`.

## Adaptive Follow-Up At 7196894fa5

The separate follow-up uses clean source
`7196894fa5b00ab1c8ffa50fc58d17aa936088e0`, including the bounded per-key
proposal lane, fenced adaptive precheck, immutable native-configuration cache
and synced-WAL SST checkpoint capture. It does not include the later follower
append batching. Go 1.27.4, Linux/amd64, CGO disabled, normal HLC renewal, mTLS,
protected policy/session admission, synchronous FSM, snapshot count 100,000,
SST option and 4 GiB Go heap target remain unchanged.

| Artifact | SHA-256 |
| --- | --- |
| Server | `12b0f8b0803fd30c903e92d81bc4ee9e7ecc5897ac84323a8546a4b782a1f253` |
| Driver | `121bfe633776666e33059e438e1149c5d08493ff35f6e640ff359cb15d62b19d` |

A new disposable-VM lease uses three voters on separate physical hypervisors
and a fourth load host. Fresh UUID/keys and all-peer offline preparation derive
from the same retained synthetic legacy fixture. Older identities and histories
are preserved, not rewound into an identity that previously served requests.

| Frozen decision cell | Primary | Hot key |
| --- | ---: | ---: |
| Highest passing / first failing calibrated control rate | 136 / 140 | 152 / 156 |
| Offered logical requests/s at frozen 80% | 108 | 121 |
| Complete alternating matched pairs / windows | 10 / 40 | 10 / 40 |
| Verified acknowledged updates including warmups | 324,000 | 194,154 |
| Unknowns / deadline misses / unsent in decision windows | 0 / 0 / 0 | 0 / 0 / 0 |
| Median successful-update p99 ratio | 0.735136 | 0.757974 |
| Second-order p99 ratio | 0.371717 | 0.429850 |
| Ninth-order p99 ratio / upper gate | 3.318612 / 0.90 | 0.875337 / 1.05 |
| Second-order successful-goodput ratio / lower gate | 1.000000 / 0.95 | 1.087457 / 0.95 |
| Decision | FAIL | PASS |

The original orchestration stopped after the completed primary failure. The
hot-key addendum was declared before hot calibration, with no intervening
diagnostic workload or binary/configuration change. Its pass cannot cancel the
primary failure. Calibration unknowns remain diagnostic, not part of the
zero-unknown decision claim. Workload, workers, values, warmups, 120-second
windows, scheduled-arrival deadline, attempts, seeded jitter and gates are
unchanged. No pair is removed.

| Primary pair | Control successful p99, ms | CAS successful p99, ms |
| --- | ---: | ---: |
| 0 | 40.783936 | 26.344200 |
| 1 | 40.645727 | 16.852059 |
| 2 | 19.134860 | 122.850335 |
| 3 | 40.549076 | 15.072777 |
| 4 | 20.018209 | 66.432668 |
| 5 | 19.690818 | 16.231664 |
| 6 | 27.148019 | 37.689895 |
| 7 | 40.394741 | 21.245589 |
| 8 | 20.865126 | 39.806621 |
| 9 | 87.270042 | 15.200265 |

Two independent offline checks recompute raw percentiles, verdict/deadline
counts and paired intervals. They reconcile every acknowledged predecessor
chain, all paired input traces, and final values/versions for 65,536 primary
keys and the single hot key. Raw artifacts and validators are retained under
`.cache/cas1535-perf-20261202/`, including `collected-final/` and separate
primary, hot, intermediate failed-source and profiled diagnostic histories.
The older 1,566-file evidence manifest was reverified without changes.

The [300-second CAS/ZSet stress at this source](https://github.com/bootjp/elastickv/actions/runs/46849334712)
passes both correctness checkers. Its fault-injected indeterminate responses
are separate from the zero-unknown numeric decision cells. Source review and
all CI passed, but do not override the failed primary performance gate.

## Index-Correlated Storage Diagnostic

A separately labeled trace build on the same source reproduced a primary
tail. This is not an acceptance campaign. For group 1, term 8, index 1,085,237,
proposal 114,430, leader ownership-to-resolution-attempt took 643.209 ms.
Follower n3 spent 639.753 ms in WAL Save, including 639.682 ms in fdatasync.
Its Ready had no older committed apply work. It queued the covering append ACK
39 microseconds after Save returned. Leader Step then advanced commit to that
index and reached receipt resolution about 2.047 ms later.

Follower n2 was already 95 indexes behind: saving index 1,085,142 took
1,209.231 ms, followed by 291.646 ms applying that older entry, including a
Pebble WAL sync. Both response paths were therefore unavailable. Moving ACK
dispatch before same-Ready apply cannot remove n3's required sync. The trace
supports this specific proposal's quorum delay, not a claim that every formal
tail has the same cause. Receipt-resolution instrumentation alone is not a
public acknowledgement or proof of payload-digest matching.

A separate native probe appends 4 KiB and calls fdatasync 6,000 times, with all
three Elastickv servers stopped. It does not use Raft, gRPC, KV or the benchmark
client. It is a storage diagnostic, not an identical WAL allocation pattern or
an adoption criterion. Each file is temporary and removed after measurement.

| Voter | Original p50 sync, ms | Original p99 sync, ms | Original max sync, ms | Relocated p50 / p99 / max, ms |
| --- | ---: | ---: | ---: | ---: |
| n1 | 0.822403 | 1.535179 | 9.943281 | 0.815189 / 1.136370 / 9.808636 |
| n2 | 5.864157 | 11.089768 | 672.130458 | 2.428380 / 4.496230 / 10.723172 |
| n3 | 5.968899 | 12.077944 | 1,407.949581 | 2.627469 / 3.822353 / 23.755969 |

The original followers use TWSC local-lvm storage on different physical hosts.
The predeclared placement-only diagnostic moves n2 to pve15intel, n3 to
pve16intel and the load VM to pve13amd; n1 remains on pve12amd. It preserves
the existing guests, disks, virtual hardware, flags and diagnostic binaries.
The tables retain both placements; they do not isolate device firmware from
filesystem, virtualization or competing host I/O. No production voter is used.

Storage isolation and the [limited follower batching](../design/2026_12_02_partial_protected_follower_append_batch.md)
are separate interventions. The latter targets additional single-entry Saves
after a stall, not the original in-progress fdatasync. Neither this probe nor
the focused batching regressions supplies a new accepted performance result.

## Combined Batching And Storage Trial At d09c8ddde8

Clean signed source `d09c8ddde85d2051cae61ee614fa6714eafa47fd` includes bounded
protected follower batching. This is a combined code-and-relocated-storage trial,
not evidence attributing improvement to batching alone. Fresh identities derive
from the identical retained legacy fixture after all-peer offline preparation.
All workload, calibration, rate-selection, deadline, retry and decision gates
remain unchanged. The trial started at 2026-12-02 15:08:24 UTC, or December 3
00:08:24 JST. Raw artifacts are in `collected-d09-final/` under the follow-up
cache. Their archive SHA-256 is
`72b7bb4a246772d8821c94fc1b694621f592b8574fa8238d06ec449170006679`.

| Artifact | SHA-256 |
| --- | --- |
| Server | `2381f3eacc01e1521b1f17f3ea0e7e3fa3ba4a9ab5ab41430e3de55d73ac557a` |
| Driver | `67577809d2e5518c6464ef9616b1cfdd8bb5730f063838633e904f4cf550d171` |

Primary calibration passes at 336/s: 40,298 of 40,320 operations succeed on time,
with 21 unknowns retained. This satisfies the unchanged 99% calibration rule,
not the decision's zero-unknown rule. The offered decision rate freezes at
268/s. Its first 30-second fresh-control warmup has 7,750 successful updates,
including one late success, 290 unknowns, 291 deadline misses and no unsent work.
It stops before the measured control, CAS arm or hot cell. No pair, final-head
proof or accepted decision result is claimed. The fresh-control payload is not
eligible for the CAS-only follower batch.

All unknowns are consecutive at the end. In scheduled second 29, median
arrival-to-send queueing reaches 971 ms, leaving about 30 ms for the RPC. Workers
start their next RPC promptly after the preceding one; load-host CPU/pressure
and server GC pause totals do not support scheduler starvation as the primary
cause. During that warmup n2 receives 399.3 MB and applies 4,852 data entries,
versus n3's 11.6 MB and 7,792 entries, matching the leader's apply count. The
leader records repeated outbound Append drops to n2. These observations support
replication pressure but do not identify the exact request-critical stall or
prove that the backlog originated during calibration.

An audit finds the old drain check tests only each node's local log/commit/apply
equality, not equality with its leader. The follow-up requires a common committed
prefix across voters before completing the existing stability check. A bufconn
regression exercises the actual observer with locally idle but divergent indexes:
99/100 and 100/101 both incorrectly pass before the fix, then are refused. This
tightens setup/bookend validation; it does not lower the rate or relax a failed
window, and it cannot retroactively validate this trial.

After evidence collection and restart with all voters caught up, a separately
instrumented 268/s diagnostic completes one pair of 30-second windows plus
30-second warmups. Unknowns, deadline misses and unsent work are zero; all
32,160 acknowledged predecessor changes, both paired traces and all 65,536 final
values/versions verify. Successful measured p99 is 29.343135 ms for fresh 1PC
and 18.075089 ms for CAS. This diagnostic uses trace-overlay server SHA-256
`f108bc72ea2fd5290d9b78cfd392fc476bb7fad3ae8c74c8d760a9092d2407ea` and the same
old driver. It does not reproduce the failure or establish its cause. Its one
pair/fixed-rate/short duration is deliberately rejected by the ten-pair numeric
validator. It is not a replacement for the failed full trial. Complete raw
archive SHA-256 is
`4d4d741c5bc65fa3401e9887e15dab12cef3e752512e3daf0f9fd2fb0c2f10b0`.

Normal and security reviews on `d09c8ddde8`, all 27 CI checks and the
[300-second CAS/ZSet stress](https://github.com/bootjp/elastickv/actions/runs/46908454366)
pass before this full trial. Fault-stress indeterminates remain distinct from
the decision windows' zero-unknown requirement. Any subsequent push requires
new latest-head reviews and CI. Adoption remains deferred.
