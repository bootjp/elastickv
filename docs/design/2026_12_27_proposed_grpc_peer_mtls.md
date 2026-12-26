# Mutual TLS for ordinary inter-node gRPC

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Scope and contract

Issue #1253 originally described a plaintext-only stack. The ordinary
runtime now supports TLS with server authentication. It still has no
rollout stage in which a node presents a client certificate to other
nodes and later requires one on peer RPCs. Protected Raft bootstrap
already owns a separate, pinned transport and session protocol.

The ordinary group listener also serves public data APIs and operator
tools. Requiring client certificates for the entire listener would
interrupt those clients. This proposal keeps them usable with server
authentication. It adds mutual authentication for node-only RPCs without
changing protobufs, Raft membership or stored data.

## Configuration

Keep the existing `--grpcTLSCAFile`, `--grpcTLSCertFile` and
`--grpcTLSKeyFile` flags. Add two options on the node auth flag set.

- `--grpcTLSPeerAuth=off` is the default. Preserve plaintext when no
  files are configured and existing server-authenticated TLS otherwise.
- `--grpcTLSPeerAuth=optional` presents the node certificate on outbound
  connections when requested. The server requests a certificate and
  verifies any certificate it receives. A client without a certificate
  remains admissible during the rollout.
- `--grpcTLSPeerAuth=required` uses the same handshake and enforces a
  verified client chain at dispatch for unary and streaming peer RPCs.
- `--grpcTLSServerName` overrides the verified name on ordinary peer
  dials. Omit it to verify each target host. The override requires TLS
  and a matching SAN on every member. A shared service name authenticates
  the cluster service, so prefer distinct target names when possible.

For either peer mode require an explicit dedicated CA bundle, leaf
certificate with any intermediates, and matching key. Use the bundle
for both directions. Check the local chain for both server and client
usage before publishing a complete pair of transport credentials.
Validate any name override against the local certificate. Reject unknown
modes, invalid combinations and incomplete files. Validate protected
bootstrap conflicts, existing migration settings and other runtime
inputs before installing credentials. A failed startup configuration
must not replace a previously installed pair. Never retry in plaintext
or turn off hostname verification. Keep TLS 1.2 as the minimum. The
standalone client helper continues to load only trust roots.

Reject the new modes or name override together with
`--raftBootstrapPeerConfigDir`. The protected transport must retain its
own credentials, identity binding and connection-specific state. Existing
protected deployments using the old TLS flags keep their current behavior.

## RPC boundary

Use Go's `tls.VerifyClientCertIfGiven` and gRPC's native TLS authentication
information on the accepted connection. In required mode a peer RPC must
have a completed TLS handshake, a peer certificate and a verified chain.
Return `Unauthenticated` before dispatch on failure. Never infer identity
from a header, token, request field or source address. Preserve all
application checks, including the independent migration, blob and admin
credentials. A client certificate alone does not authorize those calls.

Enumerate the ordinary public data and operator methods from RawKV,
TransactionalKV, Distribution, RaftAdmin, Admin and EncryptionAdmin.
Include the three LegacyRedisFenceGC methods (Inspect, Apply and
Progress) and both RedisTxnCleanup methods (Inspect and Apply). They
use the existing admin token and maintenance CLI. Exclude the peer
RPC Distribution.AttestMigrationOwnership. Retain health
and reflection access where registered. Unclassified RPCs require a
verified peer. This covers EtcdRaft including snapshots, Internal including
Forward and ForwardLeaseRead, S3BlobFetch, AdminForward and peer-only
migration services including Internal.CleanupMigration. Public and operator calls retain their
existing authentication and admission rules. Bind both server interceptors
to the same startup configuration as the listener. Preserve message size
limits, interceptor order and existing protected-runtime transport options.

Trust is CA membership. Any certificate issued by this CA for client
authentication can pass the transport check. Restrict issuance to nodes.
This mode does not pin a certificate to an individual Raft ID. Operators
needing that binding use protected bootstrap.

## Rollout, rollback and failure behavior

1. Inventory every voter, learner, group and direct peer RPC caller.
   Distribute distinct dual-purpose certificates for a dedicated CA.
   Test the advertised hostnames, chain and operator connections.
   A plaintext cluster needs a coordinated stop and restart to introduce
   server TLS. There is no plaintext detection on a TLS port.
2. From a homogeneous server-TLS fleet, roll one node at a time into
   optional mode. Existing TLS clients need no client certificate.
   Check quorum and replication after each restart, including learners.
   Old listeners can ignore the client certificate. Keep the cluster in
   this stage until every peer can present a verified certificate.
3. Exercise actual peer calls, including a leadership transfer. Then
   roll one member at a time into required mode. Verify replica progress,
   forwarding and public and operator reads after each restart. Unknown
   callers of peer-only RPCs must be provisioned before enforcement.
4. To roll back, restore optional mode everywhere before disabling
   presentation on any member. Keep TLS enabled throughout. To rotate
   issuers, roll out overlapping trust first, replace leaf certificates
   next and remove the retired issuer last. Restart to reload credentials.

## Verification

Cover invalid files and options, server-only compatibility, both mixed
stages, name verification, unary and streaming admission, the shared
Distribution service, unchanged application checks and protected startup.
In required mode, verify that both Redis maintenance services remain
reachable with a valid admin token and no client certificate and that
the admin token check still rejects missing credentials.
Use real TLS handshakes, independent server and client configurations
and generated test certificates. Run a three-process rolling transition
with replication and leadership changes. Check the normal Go, race,
lint and Jepsen suites separately from the opt-in exercise.
