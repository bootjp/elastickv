package raftengine

// LegacyFenceProtectionProtocolVersion requires a predecessor-bound
// protection proof for legacy fence retirement.
const LegacyFenceProtectionProtocolVersion = 9

// RedisTxnCleanupProtocolVersion also supports the metadata-only
// transaction cleanup entry.
const RedisTxnCleanupProtocolVersion = 10
