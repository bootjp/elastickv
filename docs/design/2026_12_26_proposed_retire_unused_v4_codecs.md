# Remove unused V4 migration codecs

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Evidence and scope

The V4 source builds its protobuf header and seal directly in
`kv/migration_v4_source_export.go` and `kv/migration_v4_source_checkpoint.go`.
Neither executable nor test callers use the reverse conversion helpers
`WireAuthenticatedHeader` and `WireSeal`. Keep the inbound conversions.

The only consumer of the stored retirement matcher and reference decoder
is a test comparing them to each other. No writer or recovery reader uses
the proposed slot identifier. The local transfer client returns
`ErrNotSupported` for source retirement. The transport still checks incoming
retirement messages, and the protobuf definitions remain part of the RPC
contract. This cleanup keeps the transport, protobuf, canonical validation,
and all live ownership and retirement metadata paths unchanged.

## Changes and verification

Remove the unused encoders and the unconnected stored-reference implementation.
Replace the comparison test with coverage of the actual gRPC codec. Check a
valid request, duplicate fields, truncation and the size limit. Compare
reachability before and after, run race tests for the affected packages and
the transport, and check lint and CI.

## Compatibility

External Go clients importing `kv/migrationwire` lose `WireAuthenticatedHeader`,
`WireSeal` and `DecodeRetirementReference`. Clients importing
`store/migrationv4` lose `RetirementReference`, its `SlotID` method,
`RetirementResult` and `MatchesStoredRetirement`. The repository has no
production callers. Restore the implementation commit if downstream users
require these symbols. No data conversion is needed.
