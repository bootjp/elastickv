# Run Redis on a separate compute host

The default endpoint serves RESP2 `GET key`. A separate grant enables
[single-key writes](#enable-single-key-writes). The client connects to
`redis-compute`, which interprets commands and returns Redis replies. The
storage-only node behind its dedicated data port resolves shard placement,
pins the snapshot and supplies the leader's time. Each GET uses one unary
RPC. Each write uses one bidirectional stream for its read, decision and
receipt. Compute has no data directory, Raft membership or fallback store.
A replacement host needs only configuration and keys.

## Before deployment

- Upgrade every storage node before enabling the compute port. Forwarded
  reads use gRPC metadata to account for bytes read on the leader. An
  older peer can read the data without applying the limit. The caller
  rejects a response that lacks the required usage information.
- Reserve a prefix such as `cache:` exclusively for Redis. The prefix must
  be 1–64 ASCII letters, digits, underscores or hyphens followed by one
  colon. The rest of a key can be binary. The grant includes **bare RawKV
  keys under that prefix** because legacy Redis strings have no namespace
  tag. Do not share this range with unrelated RawKV workloads.
- Give clients a dedicated trust domain and compute a separate one for the
  data connection. Keep the node and administrative trust roots and
  credentials off compute. Allow compute to reach only the data port.
  The ordinary node port still carries peer and KV traffic. Its access
  controls are independent of the new listener.
- Both hops require TLS 1.3 and PEM certificates and keys. Each server
  certificate must cover the DNS name or IP address used to reach it.
  Issue client certificates with the exact configured DNS SAN and client
  authentication usage. All clients admitted by one compute listener
  share its one storage grant. Rotate certificates by restarting processes.
- Use a client that sends RESP2 arrays of bulk strings without a preliminary
  handshake. The endpoint rejects `HELLO`, `AUTH`, `SELECT`, `PING`,
  scans and transactions. Authenticate at the TLS layer. Keep clients
  requiring additional commands on the combined deployment.

## Start the two roles

Build the production binaries from the repository root.

```sh
go build -o elastickv .
go build -o redis-compute ./cmd/redis-compute
```

On storage, add the following options to the existing node startup
command. Keep its usual node ID, Raft addresses, data directory, transport
security and maintenance settings. Omit the public protocol addresses
and proxy maps. Do not bootstrap an existing data directory again.

```sh
./elastickv --raftId n1 --address 127.0.0.1:50051 --raftDataDir /srv/elastickv \
  --storageOnly --computeAddress 10.0.0.10:5443 \
  --computeTLSCert /etc/ekv/storage.pem --computeTLSKey /etc/ekv/storage.key \
  --computeClientCA /etc/ekv/data-ca.pem --computeClientName compute.example \
  --computeRedisPrefix cache:
```

The example uses an existing single-node installation. Provision test
strings in combined mode before switching roles. For a cluster, retain
its original peer configuration. Bind the data listener to a private
interface and point `storage.example` at it. The listener is disabled
unless configured. An incomplete grant or TLS configuration stops startup.

On the compute host, run

```sh
./redis-compute --listen 10.0.0.20:6380 \
  --redisTLSCert /etc/ekv/redis.pem --redisTLSKey /etc/ekv/redis.key \
  --redisClientCA /etc/ekv/app-ca.pem --redisClientName app.example \
  --storageAddress storage.example:5443 --storageCA /etc/ekv/data-ca.pem \
  --computeTLSCert /etc/ekv/compute.pem --computeTLSKey /etc/ekv/compute.key
```

Use `redis.example` for the compute host. A minimal client check for
`cache:demo` with a certificate for `app.example` is

```sh
printf '*2\r\n$3\r\nGET\r\n$10\r\ncache:demo\r\n' |
  openssl s_client -quiet -connect redis.example:6380 \
    -servername redis.example -verify_hostname redis.example -verify_return_error \
    -CAfile app-ca.pem -cert app.pem -key app.key
```

Expect a bulk string, `$0` for an empty string, `$-1` for absence or
expiry, or `WRONGTYPE` for a live non-string. The example connection
closes after the idle timeout. Use a known live key to check readiness.
Compute can accept connections while storage is unavailable.

## Enable single-key writes

Upgrade the entire storage cluster first. Use the two startup commands
above with a **dedicated writer identity** and a separate trust domain for
writer clients. For example, set `--computeClientName writer.example`
and supply the matching certificate on compute. Keep the read pool on a
different storage listener with its own identity. A writer certificate
authorizes writes to the whole configured prefix, including legacy bare
keys. Restrict network access to the writer pool.

| Storage flag | Compute flag | Behavior |
| --- | --- | --- |
| Omitted | Omitted | Read-only GET |
| Omitted | `--enableWrites` | Storage rejects the write RPC before any change |
| `--computeRedisWrites` | Omitted | RESP2 serves GET only, but the storage identity can write directly |
| `--computeRedisWrites` | `--enableWrites` | GET and the commands below |

Use one logical key in the reserved prefix per command. Compute evaluates
conditions and returns the same RESP2 success, integer, old value, null
and type errors as the combined command handlers within these limits.

- `SET key value [NX | XX] [GET] [EX seconds | PX milliseconds]`,
  `SETNX key value` and `SETEX key seconds value` support binary values.
  An unconditional replacement removes any prior expiry unless a new
  one is supplied.
- `INCR key` preserves a live deadline. `GETDEL key` returns the old
  string or null. `DEL key` can also remove a collection. Replacement
  and deletion clear old representations atomically.
- A successful `SET XX` or `SET GET` on a live expiring key must set
  a deadline no later than its existing deadline. Compute returns
  `ERR conditional write cannot extend or remove an active expiry` if
  this would be violated. This prevents a delayed commit from bringing
  back an expired key. Use combined mode for that operation.
- The whole read set and update must resolve to one Raft group, including
  legacy fallback routes and empty scan ranges. Storage refuses a write
  that spans groups. On an unversioned catalog the transaction format
  must already be activated on the group. A new cluster may need time
  for activation. Keep workloads requiring these unavailable operations
  on combined nodes.

For a writer smoke test, use a fresh disposable key in the reserved
prefix. With the same TLS options as above, send the following frames
instead of the GET example.

```sh
printf '*3\r\n$3\r\nSET\r\n$11\r\ncache:probe\r\n$1\r\n7\r\n*2\r\n$6\r\nGETDEL\r\n$11\r\ncache:probe\r\n'
```

Expect `+OK` followed by a one-byte bulk string containing `7`.

## Limits and recovery

| Resource | Pilot limit |
| --- | --- |
| Pending handshakes | 16 per listener, 4 per IPv4 address or IPv6 /64 |
| Compute clients | 64 authenticated connections, one command at a time per connection |
| Frame | 16 arguments, 4,096 bytes per key, 4,224 total payload bytes by default or 69,760 with writes enabled |
| Command name and options | 128 payload bytes combined, independent of the key and value |
| New string | 65,536 bytes, including binary data |
| Collection cleanup | 1,024 rows and 512 KiB of their keys, including metadata and legacy blobs |
| Data listener | 32 authenticated connections, 8 streams per connection, 32 concurrent reads and 16 concurrent writes |
| Protobuf messages | 128 KiB request, 4 MiB response including encoding |
| Storage reads | 4 MiB per operation across all probes, cleanup, pages and peers |
| Time | 5 seconds per handshake or RPC, 60 seconds idle |
| Metadata | Up to 1,024 necessary delta values per collection |

Each listener admits a session after mTLS succeeds. Connections above
either limit are closed without evicting existing sessions. Clients behind
the same NAT or proxy share the pending handshake limit. Stagger connection
bursts and restrict access to both ports at the network boundary. Multiple
sources can still fill the pending pool.

Storage counts scan keys, stored values with their envelopes, expansion
during decompression and any rows discarded while resolving types. This
includes migration records and cold generation verification. A small
reply can therefore exceed the read limit. An ordinary read can warm
the verification cache. The limit measures logical bytes read and does
not include engine caches, allocator overhead or transient copies.

List detection stops at the first matching metadata record or delta.
When an old list delta prefix overlaps other lists' metadata, storage
skips those rows in pages under the same RPC deadline. Only the presence
of a matching delta is returned.

Each GET has its own snapshot and no application retry. Before issuing
the snapshot, storage may sample leader time once more if only Raft
indexes advanced and all commit timestamps stayed the same. The new
sample requires stable positions in every data group. A later advance
can still fail the GET, even without a user write. A busy or unreachable
group can delay or fail a read even for a key on another group.
Treat `TRYAGAIN` as a failed read.
A later GET can use a newer snapshot. `NOPERM` indicates an unauthorized
namespace. `ERR` includes incompatible storage versions, unsupported
commands and reads outside the size limits. An invalid frame closes the
connection. Only a null bulk reply indicates absence or expiry.

A write gets one snapshot and at most one dispatch. The server never
replays a decision. Pipelined commands execute in order. Handle failures
before turning on client retries.

- `TRYAGAIN write not applied` means storage did not commit this attempt.
  A new operation can see newer data. Back off before another attempt.
  Conflicting updates, a changed read boundary, expired decisions or a
  changed catalog can cause this result even with a single client.
- `UNKNOWN` means a write may have committed. Compute closes the session
  without executing further buffered commands. A lost connection with
  no reply also leaves the outcome uncertain. Reconcile outstanding
  operations before taking further action. Never replay `INCR` or
  `GETDEL` blindly.
- `NOPERM` and explicit limit and compatibility errors leave the data
  unchanged. A large collection is never partially removed.

To revoke writes, drain writer sessions and reconcile uncertain outcomes.
Remove `--enableWrites` and restart storage without `--computeRedisWrites`
to revoke the grant and retain GET.

To replace compute, start another instance with a client certificate for
the configured data identity, redirect clients, then drain or disconnect
existing sessions. To roll back, drain compute, stop its processes and
remove all `--compute*` options on the next storage restart. Restore
combined listeners and remove `--storageOnly` to serve the full Redis API.
The pilot introduces no persisted format or membership changes.
