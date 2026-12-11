# Clean up completed Redis transaction metadata

`txn-cleanup` removes a matching lock and intent by writing two tombstones
through Raft. It preserves the original transaction decision records and
never applies the intent. This operation is limited to a stable, single data
group. The admin gRPC server must have an admin token and
`ELASTICKV_REDIS_TXN_CLEANUP=true`. All members, including learners, must
support this operation before any batch can be proposed.

Supply one to sixteen exact **storage keys** per file, one hex-encoded key per
line. Derive them from lock records on an isolated restore by stripping
`!txn|lock|`. Keep the input and plan files private. The key and primary must
belong to Redis storage namespaces by default. Use `--legacy-prefix` only
for a verified namespace of legacy bare Redis keys. Such keys still require a
Redis storage primary. Use `--protect-prefix` to exclude a prefix appearing
anywhere in the storage key or primary, including encoded user keys. Both
options are recorded in the plan. The leader requires an expired lock, a
matching intent, and at least one terminal decision at or before the current
retention boundary. A plan reports whether it found a commit, a rollback, or
both. Both decisions can coexist in legacy data. Cleanup preserves both and
does not select or replay either decision.

Inspect to create a new plan and print its SHA-256. Omit `--plaintext-loopback`
for TLS, and supply `--tls-ca` when the CA is private.

```bash
elastickv-legacy-fence-gc txn-cleanup \
  --endpoints 127.0.0.1:19000 --plaintext-loopback \
  --admin-token-file /secure/admin-token --group 1 \
  --keys candidates.hex --plan reviewed.json
```

Review the key list, start times, and decision flags in the plan. Apply via
one endpoint for the current leader and supply the printed digest.

```bash
elastickv-legacy-fence-gc txn-cleanup \
  --endpoints 127.0.0.1:19000 --plaintext-loopback \
  --admin-token-file /secure/admin-token --group 1 \
  --plan reviewed.json --plan-sha256 REVIEWED_SHA256 --apply
```

One changed or missing record rejects the whole batch. An active backup pin,
an unstable Raft configuration, or a change to the expected predecessor
also prevents application. If an RPC times out, inspect the exact keys again
before submitting another request. After all locks and intents are gone,
run the separate legacy fence GC dry run to check the remaining retirement
conditions.
