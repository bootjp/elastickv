# Dedicated-Host CAS Measurement, 2026-12-02

Author: bootjp

**Decision: defer adoption.** The completed primary cell fails the predeclared
successful-update p99 criterion. This is not permission to enable the feature
or merge the implementation. Correctness evidence and a performance decision
are separate gates. The hot-key cell also stops on unknown writes, as recorded
below; it has no accepted decision result.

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

The four temporary VMs (9811-9814) were deleted after raw artifact checksum
verification and server shutdown. At 2026-12-02 00:05:45 UTC the verifier
confirmed all four absent from cluster inventory and local-lvm content, and
all eight stop/destroy tasks stopped with `exitstatus=OK`. The cleanup watchdog
and its transient units were removed by 00:07:09 UTC. Ephemeral SSH keys,
per-node TLS private keys and startup/admin credentials were deleted locally;
the public bootstrap archive remains available. No production VM was deleted.
Receipts are retained in `.cache/cas1535-host-20261202/cleanup/`.
