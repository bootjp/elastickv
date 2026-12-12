package raftengine

// MigrationCleanupFrameOpcode prefixes replicated cleanup controls. Keep this
// shared with the FSM and native proposal admission.
const MigrationCleanupFrameOpcode byte = 0x0d
