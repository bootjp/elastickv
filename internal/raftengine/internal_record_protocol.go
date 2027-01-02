package raftengine

// LegacyFenceProtectionProtocolVersion requires a predecessor-bound
// protection proof for legacy fence retirement.
const LegacyFenceProtectionProtocolVersion = 9

// RedisTxnCleanupProtocolVersion also supports the metadata-only
// transaction cleanup entry.
const RedisTxnCleanupProtocolVersion = 10

// V4RedisFenceFloorProtocolVersion supports carrying and installing a retired
// Redis fence floor in protected V4 participant entries.
const V4RedisFenceFloorProtocolVersion = 11

// ProtectedRedisFenceGCProtocolVersion supports protected retirement receipts
// and exact-version physical reclamation.
const ProtectedRedisFenceGCProtocolVersion = 12
