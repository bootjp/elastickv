# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Elastickv is an experimental, cloud-oriented distributed key-value store written in Go (module `github.com/bootjp/elastickv`, Go 1.25.0 with `toolchain go1.26.2`). It exposes multiple wire protocols (gRPC RawKV/Transactional, Redis, DynamoDB-compatible HTTP, S3-compatible HTTP, SQS-compatible HTTP) on top of a Raft-replicated, MVCC/OCC storage engine. **Not production-ready.**

## Common Commands

```bash
make test          # go test -v -race ./...
make lint          # golangci-lint --config=.golangci.yaml run --fix
make run           # go run cmd/server/demo.go (built-in 3-node single-process demo)
make client        # go run cmd/client/client.go
make gen           # regenerate protobufs (cd proto && make gen)
```

Run a single test or package:

```bash
go test -run TestName ./store/...
go test -race ./kv/...
```

If `$GOCACHE` is sandbox-blocked (macOS), create the cache dirs first (Go errors out if `GOTMPDIR` does not exist), then prefix the command:

```bash
mkdir -p "$(pwd)/.cache/tmp" "$(pwd)/.golangci-cache"
GOCACHE=$(pwd)/.cache GOTMPDIR=$(pwd)/.cache/tmp go test ./...
GOCACHE=$(pwd)/.cache GOLANGCI_LINT_CACHE=$(pwd)/.golangci-cache golangci-lint run
```

Single-node server (etcd/raft is the default backend):

```bash
go run . --address "127.0.0.1:50051" --redisAddress "127.0.0.1:6379" --raftId "n1" --raftBootstrap
```

The local Jepsen runner (builds, starts a 3-node cluster on `5005{1,2,3}` / `6379{1,2,3}` / `6380{1,2,3}` / `6390{1,2,3}`, runs DynamoDB workloads):

```bash
./scripts/run-jepsen-local.sh                     # full cycle
./scripts/run-jepsen-local.sh --no-rebuild --no-cluster  # reuse running cluster
./scripts/run-jepsen-local.sh --encrypted         # same workloads against an encrypted cluster (file KEK + storage/raft envelope cutover)
```

Direct Jepsen invocation requires isolating Leiningen state from `$HOME`:

```bash
cd jepsen && HOME=$(pwd)/tmp-home LEIN_HOME=$(pwd)/.lein \
  LEIN_JVM_OPTS="-Duser.home=$(pwd)/tmp-home" /tmp/lein test
# Same pattern under jepsen/redis/ with HOME=$(pwd)/../tmp-home etc.
```

Protobuf regeneration is version-pinned and will fail unless the toolchain matches: `libprotoc 29.3`, `protoc-gen-go v1.36.11`, `protoc-gen-go-grpc 1.6.1` (see `proto/Makefile`).

Pre-commit hook (runs `make lint`) is opt-in: `git config --local core.hooksPath .githooks`.

## Architecture

The full diagrams live in `docs/architecture_overview.md` — read it before non-trivial changes touching coordination, replication, or routing. Big picture:

- **Adapters (`adapter/`)** — Per-protocol ingress: `redis.go`, `dynamodb.go`, `grpc.go`, `s3.go`, `sqs.go` (with `sqs_auth.go` / `sqs_catalog.go` / `sqs_keys.go` / `sqs_messages.go`), `distribution_server.go` (operator/control plane). The S3 and SQS adapters share the SigV4 path (`sigv4.go`, `s3_auth.go`, `sqs_auth.go`) and static-credentials loader. `redis_proxy.go` and the standalone `cmd/redis-proxy/` implement a phased Redis-to-Elastickv migration proxy with dual-write/shadow-read modes (see `proxy/`).
- **Data plane (`kv/`)** — `ShardedCoordinator` (`sharded_coordinator.go`) is the entry point all adapters dispatch into. It resolves keys via `ShardRouter` (`shard_router.go`) against the in-memory `RouteEngine` cache, then drives `ShardStore` (`shard_store.go`) per Raft group. Transactions live in `transaction.go` / `txn_codec.go`; OCC and lock resolution in `lock_resolver.go`. Leader-only reads go through `lease_state.go`.
- **Replication (`internal/raftengine/`, `kv/fsm.go`)** — Only backend is `etcd/raft` under `internal/raftengine/etcd` (the hashicorp backend was dropped in `a35245a`; the `--raftEngine` flag only accepts `etcd` and `newRaftFactory`/`parseRaftEngineType` reject anything else). Each Raft data dir contains a `raft-engine` marker so the process refuses to reopen a dir under a different backend, and refuses to start on a dir holding legacy hashicorp artifacts (`ErrLegacyHashicorpDataDir`). The one-time hashicorp→etcd migrator (`cmd/etcd-raft-migrate`) was also removed in `a35245a`; it can be retrieved from git history at the commit before `a35245a` if a never-migrated store resurfaces (see `docs/etcd_raft_migration_operations.md`). The KV FSM (`kv/fsm.go`) applies committed entries to the storage layer and to the HLC ceiling.
- **Storage (`store/`)** — MVCC over Pebble (`mvcc_store.go`, `lsm_store.go`); OCC, TTL/expiry, snapshots (`snapshot_pebble.go`), and per-type helpers for Redis collections (`hash_helpers.go`, `list_helpers.go`, `set_helpers.go`, `zset_helpers.go`, `stream_helpers.go`).
- **Control plane (`distribution/`)** — Durable route catalog persisted in reserved keys of the **default Raft group**. `engine.go` is the read-side cache; `watcher.go` polls the catalog and applies versioned snapshots into the engine; `catalog.go` is the storage layer. Operator RPCs (`ListRoutes`, `SplitRange` — same-group split only) are on `proto.Distribution`. **All routing decisions read from the cached `RouteEngine`, not from the catalog directly.**
- **Timestamp Oracle (`kv/hlc.go`, `kv/hlc_wall.go`)** — The intended invariant: all HLC timestamps are **issued exclusively by the Raft leader** via `ShardedCoordinator` / `Coordinator`, and followers never call `HLC.Next()` for persistence. On `main` today only the non-sharded `Coordinator` (used by the demo) enforces it; `ShardedCoordinator.Dispatch` stamps on the dispatching node in legacy TSO mode and `Internal.Forward` keeps the stamp (audit gap G10 in `docs/design/2026_09_26_partial_serializable_isolation_audit.md`, fix A0b). Treat the invariant as the rule for new code. The 64-bit value splits into an upper 48-bit **physical** half (Unix ms) and a lower 16-bit **logical** counter, and the two halves take very different paths:
  - **Physical (upper 48 bits) — Raft-agreed.** The leader periodically (`hlcRenewalInterval = 1s`, window `hlcPhysicalWindowMs = 20s`) proposes a ceiling entry on every writable Raft group this node leads (`ShardedCoordinator.renewHLCLeases`; in Phase D only the configured timestamp group, `shouldRenewHLCGroup`; the non-sharded `Coordinate` has one group); FSM apply on every node calls `SetPhysicalCeiling`. `Next()` clamps the physical half to `max(wall_ms, ceiling_ms)`, which bounds how far ahead of the wall clock a leader issues. The ceiling alone does not separate leader windows: a newly elected leader applies the same ceiling and can reissue a value the old leader handed out but never logged (audit gap G10); the A0 current-term grant in the serializable isolation audit closes that.
  - **Logical (lower 16 bits) — in-memory only.** Advanced by atomic CAS on each `Next()` call; **no Raft round-trip and no consensus per timestamp**. This is what keeps issuance in the nanosecond range.
  - The coordinator and FSM **must share the same `*HLC`** instance (wired via `WithHLC` / `NewKvFSMWithHLC`) so the in-memory counter and the replicated ceiling stay coupled.
- **Process entrypoints** — `main.go` is the multi-binary server (gRPC + Redis + DynamoDB + S3 + SQS + admin + metrics + pprof) and the only file in the root package: it registers the flags on the process command line, dispatches `elastickv bootstrap ...` operator commands, and hands the parsed flags and the link-time `adminBuildVersion` to `server.Run`. The server assembly lives in `internal/server`, split by concern (flags in `flags.go`, runtime config in `runtime_config.go`, Raft groups in `shard_groups.go` / `raft_peers.go` / `raft_servers.go`, server start-up in `server_runner.go`, TSO in `tso_wiring.go`, admin wiring in `admin*.go`, S3 / SQS start-up in `s3.go` / `sqs.go`, etc.) — add new wiring to the matching file there, never to the root. It builds on the wiring layers below it: `internal/noderuntime` (topology / runtime-config parsing, bootstrap peer resolution, per-group runtimes and the address maps for `--raftRedisMap`, `--raftDynamoMap`, `--raftS3Map`, `--raftSqsMap`) and `internal/nodeauth` (node / admin gRPC auth), then `internal/encryptionwiring`, then `internal/clusterbootstrap` (protected bootstrap and the bootstrap operator CLI); `internal/adminbridge`, `internal/serverwiring`, `internal/tsowiring` and the other `*wiring` packages are leaves it calls. The import guard (`internal/testutil/cmd/importguard`) enforces that order, restricts each of these packages to the layers above it, and lets the root import only `internal/server`; `docs/design/2026_11_12_implemented_root_package_decomposition.md` records the layout. Every server flag lives in a per-area struct under `server.Flags` (`internal/server/flags.go`) that `Run` passes down; register a new flag on its area's struct, never as a package global. Only `main()` reads `cliFlags` (`TestCLIFlagsReadOnlyByMain`), and the server package never touches `flag.CommandLine` (`TestServerFlagsNotBoundToCommandLine`; the subprocess half of `TestShutdownProcess` binds its own copy because it is itself a process entry point). SigV4 static credentials load via `internal/serverwiring`. SQS exposure is opt-in via `--sqsAddress` (with `--sqsRegion` and `--sqsCredentialsFile`); leave `--sqsAddress` empty to disable. `cmd/server/demo.go` is a single-process 3-node demo. `cmd/client/`, `cmd/redis-proxy/`, `cmd/elastickv-admin/`, and `cmd/raftadmin/` are standalone tools.

## Conventions

- `gofmt` + the linters in `.golangci.yaml` (`gocritic`, `gocyclo`, `gosec`, `wrapcheck`, `errorlint`, `mnd`, etc.) are enforced. Avoid `//nolint` — refactor instead.
- Errors: wrap with `github.com/cockroachdb/errors` (the `wrapcheck` linter enforces wrapping at boundaries).
- Logging: structured `slog` with stable keys (`key`, `commit_ts`, `route_id`, …).
- Test files are co-located (`*_test.go`); prefer table-driven tests. `pgregory.net/rapid` is available for property tests (`store/mvcc_store_prop_test.go`, `adapter/grpc_transcoder_prop_test.go`).
- After changes to replication, MVCC, OCC, or the Redis adapter, run the relevant Jepsen suite — these are the integration-level safety net.
- When code review surfaces a defect (incorrect behavior, regression, edge case), **first add a failing test that reproduces the issue, then make it pass with the fix**. Push the test and the fix together (one commit or two adjacent commits) so the regression is locked down. Do not respond to a review-identified defect with a fix-only change.
- HLC: do **not** issue persistence timestamps from non-leader nodes; OCC decisions assume leader-issued ts. **Never use the local wall clock (`time.Now()` / `hlc_wall.go` directly) for snapshot reads, MVCC visibility checks, OCC validation, lease/expiry decisions, or any other ordering-sensitive read** — always go through `HLC.Next()` (writes/commits) or the leader-issued read timestamp pipeline. Local wall clocks are only valid for diagnostics/metrics and as the input that bounds the physical ceiling. Keep wall clocks reasonably synchronized across nodes.
- Route catalog mutations must go through `SplitRange` (or future control-plane RPCs) so the catalog version bumps and watchers fan out — never write catalog keys directly.
- Component dependencies point one way (leaves and `store` at the bottom, then `distribution`, `internal/raftengine`, `kv`, then `internal/filesystem` / `monitoring` / `adapter`, with binaries on top). `internal/testutil/cmd/importguard/layers.go` encodes the allowed directions and `scripts/check-production-imports.sh` (CI `go-test.yml`) enforces them on production code. Only `internal/server`, `cmd/`, `internal/raftengine/...`, `internal/snapshotoffload`, `internal/encryptionwiring` and `internal/clusterbootstrap` may import the concrete `internal/raftengine/etcd` backend. Every production package outside `cmd/` and the root must have a layer rule or an import allowlist (`importAllowlists`, which names every module package each data-plane and wiring package may import); the guard fails on a package with neither, so a new package declares its place when it is added. If a change needs an upward import, invert it (an interface or callback owned by the lower package) instead of relaxing a rule.
- Follow the [commit workflow](AGENTS.md#commit--pull-request-guidelines). Run `git commit-with-why --provider=manual --signoff` and state why the change is needed in a short imperative subject with an optional scope. Before confirming, check the reason and verify that the required DCO sign-off matches the author.
- PR descriptions should call out behavior change, risk, and the test evidence (`go test`, `make lint`, relevant Jepsen suite).

## Self-review of code changes

After every code change, run **five independent review passes** — one lens at a time, do not collapse them. Each lens has a different failure mode and merging them tends to skip cases. Record the result of each pass (even a one-line "no issues") in the PR description.

1. **Data loss** — Can any committed write be lost or silently overwritten? Check Raft propose/apply ordering, FSM idempotency, snapshot/restore round-trips, Pebble sync semantics (`lsm_store_sync_mode_*`), TTL/expiry deletes, retention/compaction (`store/mvcc_store_retention_test.go`, `kv/compactor.go`), and crash-restart paths. New failure modes (`return nil` after an error, swallowed `Apply` errors, missing `WAL.Sync`) are the usual culprits.
2. **Concurrency / distributed failures** — Race conditions, lock ordering, deadlocks, leader change mid-operation, follower forwarding while leadership flips, partial Raft membership changes, partition + heal, slow follower, snapshot-during-apply, OCC conflict resolver paths (`kv/lock_resolver.go`), and the lease-read window (`kv/lease_state.go`). Run the relevant `go test -race` and the matching Jepsen suite.
3. **Performance** — Hot-path allocations, lock contention, fan-out across shards, extra Raft round-trips per request (especially anything that would force consensus on a per-`Next()` HLC tick), N+1 reads against Pebble, Lua/transcoder churn (`adapter/redis_lua_pool.go`, `adapter/grpc_transcoder.go`), and metric cardinality. Check existing benchmarks (`*_benchmark_test.go`) and add one if a hot path changed.
4. **Data consistency** — MVCC visibility, OCC commit-ts ordering, HLC physical-ceiling invariant, snapshot read isolation, route-catalog versioning + watcher fan-out, cross-shard transaction atomicity (`kv/transaction.go`, `kv/txn_codec.go`), DynamoDB/Redis adapter semantics versus the upstream contract, and the lease-read freshness bound. Reads that bypass `HLC.Next()` or the leader-issued read pipeline are bugs.
5. **Test coverage** — New/changed branches must have unit tests (table-driven, co-located `*_test.go`); property tests via `pgregory.net/rapid` for codecs/transcoders; OCC/HLC/MVCC behavior changes need targeted tests under `kv/` and `store/`; replication/Redis/MVCC changes need the corresponding Jepsen workload. If a reviewer found the defect, the regression test (per the convention above) must be in the same PR.

## Design Documents

`docs/design/` is dated proposals and as-implemented records. Filenames carry one of three lifecycle markers:

- `*_proposed_*.md` — Design accepted, no implementation yet (or implementation just started).
- `*_partial_*.md` — Some milestones / phases of the design have shipped, but the full proposal is not yet complete. The doc tracks which milestones have landed and what remains. Example: `2026_02_18_partial_hotspot_shard_split.md` (Milestone 1 of the hotspot-split design has shipped; later milestones are still open).
- `*_implemented_*.md` — All milestones of the proposal have shipped; the doc is preserved as the as-built record.

Check this directory before designing anything new — there is likely a recent precedent (HLC lease, FSM compaction, S3 adapter, lease reads, Lua commit batching, TTL inline value, centralized TSO proposal, hotspot shard split, etc.). `docs/design/README.md` indexes them.

**Design-doc-first workflow.** For any change that goes beyond a single-file edit — new feature, new adapter, new control-plane RPC, schema/wire-format change, or any modification touching replication / MVCC / OCC / HLC / routing — **write a `*_proposed_*.md` design doc first and land it before the implementation**. Do not start implementation until the proposal has been reviewed and accepted. The PR may carry both the doc and the implementation (in that order: doc commit first, implementation commits after) as long as the doc is reviewable on its own. Lifecycle transitions: rename `*_proposed_*.md` → `*_partial_*.md` once the first milestone ships (and update the doc to record what landed and what is still open); rename `*_partial_*.md` → `*_implemented_*.md` once the final milestone ships. Use `git mv` so the history follows the rename.

**Branch and PR naming.** Work that has a design doc is done on a branch named `design/<slug>`, where `<slug>` is the design doc's slug with hyphens instead of underscores (doc `docs/design/2026_09_26_proposed_positioning_and_roadmap.md` → branch `design/positioning-and-roadmap`). The first line of the PR body is `Design: docs/design/<file>`. This is how reviewers, and the `code-review` skill's Spec axis, locate the spec.

## Agent skills

The `mattpocock-skills` Claude Code plugin is installed. Its engineering skills read the files under `docs/agents/`; the rules below adapt the plugin's defaults to this repo. Repository artifacts they produce (design docs, `CONTEXT.md`, `CONTRIBUTING.md`) are written in English.

### Issue tracker

GitHub Issues on `bootjp/elastickv` via the `gh` CLI, **for externally reported issues only**. The maintainer's own work is never filed as an issue: the spec is a design doc and its milestone list is the plan. `to-tickets` and `wayfinder` are not used. See `docs/agents/issue-tracker.md`.

### Specs

`docs/design/` is the spec of record. When a skill says "publish the spec to the issue tracker" (`to-spec`), write `docs/design/YYYY_MM_DD_proposed_<slug>.md` instead, on branch `design/<slug>`, and open a PR (see **Branch and PR naming** above). `implement` takes the design doc path as its spec; `code-review` finds it through the PR body's `Design:` line.

### Decisions (no ADRs)

Do not create `docs/adr/`. A decision tied to a feature goes in that feature's design doc under a `## Decisions` heading; a cross-cutting invariant goes in **Conventions** above. When `domain-modeling` offers to record an ADR, record it in the relevant design doc instead.

### Triage labels

Default vocabulary: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix` (each label string equals its role name). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `CONTEXT.md` at the repo root (glossary only). Use its vocabulary in identifiers, doc titles, and test names. See `docs/agents/domain.md`.
