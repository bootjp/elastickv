# Adapter-independent gRPC request handling

Status: Implemented
Author: bootjp
Date: 2026-12-25

## Scope and review

Keep shared RPC handlers independent of the protocol that originated an operation.
An adapter that uses ordinary KV keys should be able to use point reads, scans,
writes, forwarding and migration without adding a branch to a shared handler.
If an adapter introduces a durable key layout with special ownership rules,
those rules belong to the key layout and must be available even on a replica
that never starts the adapter.

Milestones 1–3 shipped in #1694. Regression tests cover the
existing behavior, shared RPC handlers delegate protocol-specific decisions,
and migration export uses the bracket's selection rules.

Milestone 4 separates key projection from catalog execution. See the
[KV route projection design](2026_12_25_implemented_kv_route_projection.md)
for the comparison against 4735f4348. The wire format and split-key
normalization order remain unchanged.

## Current behavior

At `5ccfbc74a`, `adapter/grpc.go` already translates RawKV and TransactionalKV
requests into generic reads and mutations. The coupling appears in other RPCs
and in the code they call.

| Path | Current dependency | Proposed owner |
| --- | --- | --- |
| `Internal.RelayPublish` | Concrete Redis relay | A publisher supplied at startup |
| `Internal.ExportRangeVersions` | Filesystem scan bounds, S3 bucket decoding and legacy list value checks | `distribution.MigrationBracket` and the source group's ownership predicate |
| `Distribution.SplitRange` and `StartSplitMigration` | Filesystem boundary normalization and hotspot reporting | KV split-key projection and a separate observer |
| Admin backup selection | A second list of adapter names and switches over individual flags | `internal/backup.AdapterSet` |
| Shard reads, writes and Raft apply | Physical prefix checks mixed with catalog lookups and write fences | Deterministic key projections in `kv` |
| Dedicated `S3BlobFetch` peer RPCs | Storage key construction, payload limits and metrics | Blob transport configuration supplied at startup |

The migration path illustrates the risk. A bucket's metadata may be stored
outside its logical route interval. Several slices can intersect a bucket's
object routes. Exporting metadata to each slice can make export and cleanup
disagree about which group owns it.

## Decisions

### Keep operation semantics in the shared handler

The handler authenticates the caller, enforces admission and leadership,
validates request bounds, translates protobuf fields, invokes the operation
and maps results to the existing gRPC status and response. It does not infer
an adapter from a key prefix, decode an adapter value or choose an adapter
implementation based on a request field.

For publication the dependency is a single
`Publish(channel, message []byte) int64` method. Preserve byte strings and
the zero-subscriber result for an absent relay. For backup, validate names
through the backup module. An empty adapter selection enables all supported
adapters. BeginBackup rejects an unknown adapter or a scope excluded by its
adapter selection with `InvalidArgument`. StreamBackup rejects a scope outside
an explicit BeginBackup scope set. If BeginBackup selected only adapters,
a stream may request any known scope, but the adapter filter still applies
before classification. A request solely for excluded adapters returns an
empty stream.

Keep the existing dedicated blob service name and peer credential separate
from Admin. Bind the digest-to-key function, maximum payload size and digest
mismatch callback when constructing that service. A sender cannot choose a
storage namespace or raise a limit. Preserve digest checks, push gates,
timestamp validation and the peer-local MVCC watermark. Fetch, push and
repair must use the same digest mapping. Production keeps
`s3keys.ChunkBlobKey` because migration exclusion and local reclamation both
depend on that namespace. Alternate mappings are confined to isolated tests.

Both split RPCs apply the existing route-key normalization followed by the
filesystem split boundary rule. Only SplitRange reports a file hotspot when
normalization changes the supplied key and the boundary is rejected.

### Separate projection from execution (milestone 4, separate review)

Key projection is a pure operation on the persisted bytes and the operation
kind. It can produce an exact logical key, a half-open interval, several
ordered lookups or a conservative full-catalog lookup. The shard store
resolves related lookups against one catalog version. It retains the existing
read fences, staged visibility checks, pagination, ordering and owner filtering.

| Input | Required behavior |
| --- | --- |
| Plain key or unknown prefix | Preserve the bytes and ordinary range clamping. Existing reserved control keys remain protected. |
| Transaction wrapper | Resolve the embedded key consistently with its data row. Preserve the physical key for storage. |
| Wide-column or stream scan | Project the encoded user key. Include legacy routes where required. Only canonicalize families with a legacy physical point representation. |
| Bucket auxiliary row | For reads, retain the raw fallback and check the logical owner's staged and live versions, including tombstones. |
| Filesystem chunk or usage row | Preserve virtual chunk intervals, raw coverage for mixed scans, and owner filtering for usage rows. Normalize both split paths to the same indivisible boundary. |
| Prefix deletion | Distinguish exact table ownership from prefix ranges. A partial prefix that can span owners must cover every possible owner. |
| Resolver-owned partition | Use the source group resolver for export. Preserve the cleanup replay distinction between bare and wrapped keys described below. |

Point routing, scan coverage, split boundaries and the conservative interval
used for write floors have different contracts. In particular, a scan may
need two physical sources while a write has one owner. A single normalized
key cannot replace all of these operations. Only the catalog and the existing
resolver determine group IDs. No local registry of enabled adapters may
influence Raft apply.

The scan planner distinguishes three outcomes. An ordinary scan falls back
to the existing raw interval and clamping rules. A full-catalog scan explicitly
requests an unbounded interval. A projected lookup that finds no owner returns
an empty selection. Falling back to a raw scan in the last case could expose
rows left behind after a split.

Resolve the ordered queries with `Engine.ResolveRoutesWithVersion`. For
legacy point fallbacks, append only groups absent from the primary result.
For staged scans, preserve the migration job and both route bounds in the
deduplication key. A group can serve multiple disjoint staged intervals.
The executor must retain their individual visibility checks.

### Share migration rules

Construct an export selection from the bracket's family, raw bounds,
exclusions, logical route interval and source ownership predicate. The result
contains physical scan bounds, a key filter and an optional version filter.
Copy request-owned bounds and exclusion buffers before retaining them.

1. Apply raw bounds, control-key exclusions and family shape checks before
   selecting any version. User exports always exclude known internal rows.
2. Use the source ownership predicate for ordinary rows. Fail closed when
   ownership cannot be established. Preserve resolver handling of wrapped keys.
3. For legacy `Internal.ExportRangeVersions`, accept a valid raw-range match
   or the slice containing the bucket route start for auxiliary rows. V4
   manifest exports accept only the slice containing the bucket route start.
   Mere overlap with the bucket's object routes is insufficient in either path.
4. Defer ambiguous legacy list metadata to the value-aware version check.
   Preserve the conservative rule for tombstones. Keep physical filesystem
   bounds when supplied and derive them from the logical interval otherwise.

Export derives route-check flags from the family because the export request
does not carry them. For bucket metadata, generation and cleanup rows the
decoded predicate takes precedence over the ordinary owner predicate.
Cleanup uses the flags already present in the replicated command. Preserve
family IDs, cursors, page budgets and the existing replay behavior.

Export unwraps transaction keys before probing the partition resolver.
Cleanup excludes bare partitioned rows by their physical prefixes. An intent
wrapping such a row still follows the bracket's route check, which resolves
the embedded key to the global route. With that check enabled and raw bounds
satisfied, the intent matches only if the logical interval includes the
global route. New split plans reject that interval. Keep this distinction for
replay of existing commands without consulting a process-local resolver.

## Review fixtures

Compare these cases at the public operation or RPC, using the same catalog,
versions and request on the baseline and the candidate. Expected results
must be independent of the proposed projection functions.

| Case | Observable result | Existing coverage |
| --- | --- | --- |
| Export metadata for bucket B over only the object interval from `m` to `z` in generation 7 | No metadata versions. A separate request containing the raw metadata key still returns its version. | `adapter/internal_migration_test.go` |
| Export with both route bounds empty | `InvalidArgument` before the first store page, even if physical scan bounds are present. | `adapter/internal_migration_test.go` |
| Split on a transaction-wrapped chunk key | Both split paths agree on the file boundary. A normalized collection key at a boundary must not increment the file hotspot counter. | `adapter/distribution_server_test.go` |
| Scan two disjoint intervals on one group, then repeat in reverse with a staged tombstone | Each visible key appears once. The deleted key stays absent even when a live copy remains. | `kv/shard_store_test.go` |
| Delete a broad internal prefix intersecting a fenced owner | Reject the operation before applying any deletion, including when point bypass markers are present. | `kv/fsm_migration_fence_test.go` |

These files contain starting cases. Exercise the combined cases above before
claiming parity. For paged operations compare each cursor and the terminal
page as well as concatenated rows.

## Alternatives

- **Send precomputed routes from each adapter.** This would require a wire
  contract for stale catalog versions and independent validation of every
  supplied route. It cannot by itself handle replay of existing Raft entries.
- **Register key decoders when an adapter starts.** Two voters with different
  listeners could apply the same command differently. Startup injection is
  suitable for notifications and transport configuration only.
- **Keep the change at the RPC layer.** This is a useful first milestone.
  It leaves duplicated ownership and scan rules in the execution path, so
  review the routing milestone against its own parity tests.

## Rollout and acceptance

No protobuf, persisted key, Raft command, timestamp authority or permission
change is proposed. Each milestone can be reverted independently without
rewriting data. A difference in ownership, visible versions or write-fence
decisions stops rollout and requires separate review.

1. **Pin current behavior.** Capture representative physical keys and expected
   route IDs, raw bounds, scan results and rejection codes on the baseline.
   Include split boundaries, partial prefixes, stale route versions and
   disjoint ranges on the same group.
2. **Decouple RPCs.** Exercise a non-Redis publisher with binary payloads,
   backup selection with unknown and excluded scopes, both split RPCs and
   a blob service with a different key function and size limit. Verify
   unauthenticated and non-leader requests still fail at the same gates.
3. **Unify export selection.** Run export and cleanup fixtures for bucket
   boundaries, legacy list deltas, filesystem intervals, wrapped partition
   keys and an opaque user namespace. Compare accepted versions and cursors.
4. **Isolate KV projections.** Compare point, scan and prefix-write plans
   against the baseline. Include old and new physical rows on different
   shards, staged tombstones, reverse pagination and explicit-group reads.
   Check that a plain scan does not acquire extra point reads or a catalog-wide
   scan. Verify identical apply decisions with different listeners enabled.

Run the affected Go tests per milestone, then `go test ./...`, the repository
lint suite and both Jepsen test suites. Record failures and any unavailable
suite separately. A successful build alone does not demonstrate route parity.
