# Remove unused V4 migration codecs

Status: Implemented
Author: bootjp
Date: 2026-12-26

## Evidence and scope

The V4 source builds its protobuf header and seal directly in
`kv/migration_v4_source_export.go` and `kv/migration_v4_source_checkpoint.go`.
Neither executables nor tests used the reverse conversion helpers
`WireAuthenticatedHeader` and `WireSeal`. The inbound conversions remain.

The only consumer of the stored retirement matcher and reference decoder
was a test comparing them to each other. No writer or recovery reader used
the slot identifier. The local transfer client returns
`ErrNotSupported` for source retirement. The transport still checks incoming
retirement messages, and the protobuf definitions remain part of the RPC
contract. This cleanup keeps the transport, protobuf, canonical validation,
and all live ownership and retirement metadata paths unchanged.

## Changes and verification

The unused encoders and stored-reference implementation were removed.
`TestMigrationV4TransportValidatesSourceRetirement` in
`adapter/migration_v4_transport_test.go` replaced the comparison test. It
checks a valid gRPC request, every truncated prefix, a duplicate field
within the size limit and an oversized request.

## Compatibility

External Go clients importing `kv/migrationwire` lose `WireAuthenticatedHeader`,
`WireSeal` and `DecodeRetirementReference`. Clients importing
`store/migrationv4` lose `RetirementReference`, its `SlotID` method,
`RetirementResult` and `MatchesStoredRetirement`. The repository has no
production callers. Reverting `d2bc8e5ef` restores the symbols if downstream
users still need them. No data conversion is needed.
