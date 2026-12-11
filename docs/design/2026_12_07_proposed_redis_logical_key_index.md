# Redis logical key index

ElasticKV's Redis wildcard reads currently enumerate physical MVCC keys, map them to Redis names, and test logical existence. A range containing millions of deleted collection records takes seconds even when it returns zero names. SCAN repeats that work on each page.

## Decisions

* Keep a conservative candidate index under `!txn|meta|redis-key-index/`, followed by the binary Redis key. A fixed MVCC version keeps one physical candidate per name and never advances the data watermark. An indexed read tests candidates with the existing type and TTL predicates at its fenced timestamp and checks the element or blob that makes a collection enumerable. For example, LPOP can remove the last list item while list metadata remains. Keep the existing wall-clock expiry semantics.
* Stage candidates in the same Pebble batch as Raft data and prepared transaction intents. Map both current collection keys and compatibility encodings, including bare keys written through RawKV. Deduplicate the physical candidate row across updates. Candidate rows do not change the transaction's write set, OCC verdict, commit timestamp, or applied index. A prepared transaction can add a candidate before it becomes visible. The normal read path resolves its data locks before deciding visibility.
* Treat the candidate index as a replica-local projection of that replica's applied log. An old binary can still apply the underlying log. Each process establishes read coverage afresh after leadership, membership, route catalog, or store incarnation changes. Snapshot data may carry candidate rows. Coverage is never inherited from a snapshot, another replica, or a previous leader term.
* First support a Pebble replica leading the one active route that owns the whole data keyspace. Other topologies use the current scan path. Rebuilding on the destination is required before enabling indexed reads after a move. This protects historical rows whose placement was decided under older Redis routing encodings.
* Enable the projection by default when the server is configured with exactly one Raft data group. A dedicated TSO group does not count as a data group. Set `ELASTICKV_REDIS_KEY_INDEX=false` to disable it. Configurations with several data groups skip projection writes. A single data group begins indexed reads after the route and coverage checks pass. Deletes and FLUSH preserve the candidate namespace, and reads filter candidates against the same view of the underlying data. Candidate cardinality therefore tracks names seen since the build and grows on workloads that continually create new names. A future reclamation pass needs a source-version or fence check to avoid racing a recreate.

## Build and cutover

Start tracking new writes before taking a fenced build snapshot. Enumerate candidate names using the legacy path, insert missing names locally in bounded batches, and also scan preexisting prepared intents. Backfill writes only derived rows and does not advance the applied index. Check that an index read and the legacy enumerator give identical sorted results at the same MVCC timestamp and expiration instant. A concurrent write may add a candidate absent at that timestamp. During verification, a view change invalidates the build and starts a fresh pass. Request-scoped read pins protect the selected snapshot for each pass.

KEYS reads all matching candidates. SCAN uses the logical key ordering and a bounded page of candidates, with an opaque numeric handle for the last examined key on the serving leader. The cursor records its pattern and the index view. A zero-match page can still advance. A lost, expired, or evicted cursor or a changed view returns an error that allows the client to restart from zero. Legacy numeric offsets continue through the old path until that iteration ends, with their existing behavior under concurrent changes. Each new page takes a fenced snapshot and evaluates expiry once.

## Retention

Redis OCC fence records remain under `!redis|txn-wide-*`. Candidate extraction skips this namespace. The [legacy fence GC procedure](../operations/legacy_redis_fence_gc.md) retires eligible empty-valued fences through Raft. Its background worker removes retired records once the local retention watermark and replicated conflict floor permit reclamation.

An index candidate keeps its single fixed version after deletion or expiry of the logical key. Normal MVCC compaction preserves that version. Indexed reads skip orphaned candidates after checking visibility. Workloads that continually create distinct names can therefore increase index size and the number of candidates visited.

## Acceptance

Compare legacy and indexed enumeration across bare strings, prefixed strings, legacy blobs, wide collections, binary-prefix siblings, stream metadata, deletion, and expiry. Check visibility and candidate publication for successful and rejected Raft mutations and for prepared writes. Exercise concurrent writes between enumeration and publication, plus restart, route change, and cursor loss. Assert that indexed SCAN visits at most its candidate-page budget even if matches are sparse.
