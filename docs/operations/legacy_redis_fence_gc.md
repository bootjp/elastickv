# Legacy Redis fence garbage collection runbook

`elastickv-legacy-fence-gc` processes legacy conflict fences for Redis hashes, lists, sets, and sorted sets from a candidate list. The dry run queries the target Raft leader. Applying a plan requires administrator authentication, stable ownership of the entire keyspace by one data group, a stable Raft configuration, and protocol support on every replica that applies the log. The public `RawDelete` endpoint continues to reject internal keys.

See the [design document](../design/2026_12_04_implemented_legacy_redis_fence_gc.md) for the apply-time checks and resume protocol.

The CLI reuses the Raft tombstones and conflict-validation boundary introduced in PR #1596. For each candidate, it compares the exact MVCC version at capture with the latest version observed during the dry run. Before each proposal, the leader checks the candidate and its logical-key protection at a settled Raft index. Apply verifies that the protected state still corresponds to the preceding Raft entry and checks the fence value and latest version again. An intervening entry leaves the receipt cursor unchanged so the same plan can resume. It retains fences when the associated logical key still has data or metadata, when the key was recreated or the fence was updated before Raft apply, or when it cannot confirm the legacy format. These rules apply to every key name. The existing background GC checks each replica's retention boundary and configuration before reclaiming the history physically. Disk usage reflects reclamation after compaction.

## Inputs and execution

- Pass `candidates.hex.gz` to `--candidates`. The decompressed file contains one hex-encoded internal key per line. The SHA-256 covers the decompressed bytes, including line endings.
- Pass the original capture manifest, `dry-run.json`, to `--manifest`. The CLI reads `snapshot`, `candidate_count`, and `hex_manifest_sha256`.
- Pass the original `checkpoint.json` to `--checkpoint`. `Cursor` is the number of processed rows and must equal the sum of `Deleted`, `Protected`, `Updated`, and `Absent`. The legacy checkpoint lacks a candidate digest, so verify that the two files came from the same job. The plan records both the SHA-256 of the exact checkpoint bytes and the candidate digest.
- Pass a local, read-only copy of `fsm.db` from the immutable source snapshot to `--capture-db` and the snapshot name from the manifest to `--capture-snapshot`. The CLI uses the database's persisted Raft applied index and commit HLC and looks up the latest captured version of each candidate by key. Use the boundary from that database. A wall-clock-derived HLC ceiling or the boundary from another Raft snapshot cannot establish the capture boundary.
- Pass JSON to `--writer-evidence` that attests that the legacy empty values came from Redis fence writes. In `source`, reference the reviewed write path or change history. If you cannot establish the provenance, omit this flag and run the dry run. The evidence file uses this format.

  ```json
  {
    "snapshot": "<manifest snapshot>",
    "candidate_sha256": "<manifest hex_manifest_sha256>",
    "legacy_redis_writer_only": true,
    "source": "<reference to operational records or audit evidence>"
  }
  ```

Configure an admin token and set `ELASTICKV_LEGACY_REDIS_FENCE_GC=true` on every upgraded node in the Raft data group. The CLI uses TLS for admin connections by default. Restrict access to the admin token file. Use `--plaintext-loopback` for isolated local validation or through an authenticated local tunnel.

```bash
go build ./cmd/elastickv-legacy-fence-gc

common=(
  --endpoints "$RAFT_ADMIN_ENDPOINTS" --group "$GROUP_ID"
  --admin-token-file "$ADMIN_TOKEN_FILE" --tls-ca "$ADMIN_CA"
  --candidates "$CANDIDATES" --manifest "$MANIFEST"
  --checkpoint "$OLD_CHECKPOINT" --writer-evidence "$WRITER_EVIDENCE"
)

./elastickv-legacy-fence-gc "${common[@]}" \
  --capture-db "$CAPTURE_DB_COPY" --capture-snapshot "$CAPTURE_SNAPSHOT" \
  --plan "$NEW_PLAN" --rate 16 --limit 160

./elastickv-legacy-fence-gc "${common[@]}" \
  --apply --plan "$NEW_PLAN" --plan-sha256 "$REVIEWED_PLAN_SHA256" \
  --rate 1 --max-batches 1
```

The dry-run JSON reports `eligible`, `protected`, `updated`, `absent`, and `unknown` counts. `--limit` caps the number of rows examined starting immediately after the old checkpoint. The plan records only candidates eligible for retirement and their versions. Apply revalidates the plan, original inputs, and evidence before sending rate-limited batches of up to 16 candidates.

In the apply result, `acknowledged` counts processed entries in the plan. The old checkpoint cursor counts rows in the original list. `retired` counts tombstones committed through Raft, and `skipped_at_apply` counts candidates retained after revalidation. If a response is lost, the CLI reconciles it using the cursor and request SHA-256 persisted through Raft. If the CLI stops, rerun it with the same plan and SHA-256. After a leader change, the CLI reads the receipt from the new leader. The original checkpoint and candidate list are read-only inputs.

## Production rollout

1. Confirm that the old deletion job has stopped. Verify that the Proxmox Backup Server (PBS) backup completed successfully, passed verification, and includes the active volumes after the NFS migration. Restore the applicable recovery point in isolation and check sample Redis reads and data consistency. Record the recovery point and backup task ID.
2. Confirm that all Raft members are upgraded and caught up. Enable the single-group Redis fence GC worker for physical reclamation. Schedule retirement outside backup windows and configuration changes. Coordinate the restore and rejoin procedure before planning a rollback to an older binary. A binary without legacy GC support halts when replaying a legacy retirement entry.
3. Record a 10-minute baseline during normal load for each replica's free local disk, the Raft gap between commit and applied indexes and the catch-up time, and Redis `GET` and `SMEMBERS` p95 latency. Use the stricter of the initial limits below and the existing operational SLOs. Use the same observation window after the first apply.

   | Signal | Initial stop condition |
   | --- | --- |
   | Local disk on any replica | Free space drops below 20% or 20 GiB, or the replica lacks the temporary space needed for the planned snapshot. |
   | Raft apply lag | The commit-to-applied gap exceeds 1,000 entries or the catch-up time exceeds 5 seconds for 1 minute. |
   | `GET` or `SMEMBERS` p95 latency | Three consecutive one-minute observations exceed 1.25 times baseline or the operational SLO. |
   | Apply and operational state | An apply response cannot be reconciled, the leader or membership changes, a backup pin becomes active, or monitoring data is missing. |

4. Review the production dry-run counts and evidence and record the SHA-256 of a small plan. The candidate list has 3,963,366 unprocessed rows. Use the dry run to determine how many of the examined candidates are eligible.
5. Start with one batch at an average of no more than one candidate per second. A batch can apply up to 16 candidates together. If a stop condition is met, send SIGINT to stop issuing requests, then reconcile the last apply using the same plan. Continue with small batches from the same plan once the monitored signals remain stable and you have checked Redis reads and disk reclamation.
6. Retain the plan SHA-256, JSON output, monitoring time series, and applied counts. Preserve the source data and handle retention of the old NFS storage through a separate operational procedure.

## Isolated validation

The `fsm.db` copied from the source snapshot contained a persisted Raft applied index and commit HLC. The decompressed candidate list matched the SHA-256 in the capture record and contained 9,965,670 rows. The original checkpoint recorded 6,002,304 processed rows.

The full isolated copy elected a Raft leader. Unresolved transactions triggered the safety checks, and zero fences were retired. The original candidate list and checkpoint were unavailable in temporary storage on retry, so the classification totals for the full list remain unverified.

A second isolated restore loaded the committed data from the same capture into a fresh Raft configuration. The CLI retired one control fence of known origin. Two test fences associated with live logical keys were protected at Raft apply. The names, types, and value hashes of all 938 logical Redis keys and the 19 source fences checked were identical before and after apply. The dry run classified 14 of those source fences as protected and 5 as unknown.

### Synthetic dry run and apply

The following results are from the initial implementation. A separate Raft test verifies the current protection rule using candidates with a shared key prefix.

| Data | Examined | Eligible | Protected | Updated | Absent | Unknown |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Restored synthetic snapshot | 5 | 4 | 1 | 0 | 0 | 0 |

After the dry run, `SADD` recreated one of the keys. Raft processed all four planned candidates, retired three fences, and protected the fence for the recreated key. Reapplying the same plan returned the same committed result. The validation checked responses from `GET`, `SMEMBERS`, `HSET` and `HGET`, `RPUSH` and `LPOP`, and `ZADD` and `ZSCORE`.

### Tests and compatibility

- Targeted Go tests covered key recreation after planning, stopping under a backup pin, protecting a live logical key among candidates with a shared prefix, resuming after a leadership change in a three-node group, and detecting conflicts on stale reads after physical reclamation.
- The main Jepsen harness passed 494 tests with Java 21 and the Redis submodule at its pinned commit. The standalone Redis submodule run stopped because it could not resolve the `jepsen.redis` namespace.
- The Protobuf compatibility check passed against the pre-change `proto/`. The full Go suite reached the four-minute timeout in multiple packages and reported a filesystem process shutdown test failure.
- Lint found no issues in the changed Go packages.
