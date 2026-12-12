package raftengine

// MigrationCleanupFrameOpcode prefixes replicated cleanup controls. Keep this
// shared with the FSM and native proposal admission.
const MigrationCleanupFrameOpcode byte = 0x0d

// MVCCHistoryFrameOpcode multiplexes holds, exact cleanup and reclamation.
const MVCCHistoryFrameOpcode byte = 0x60

// RetireV4SourceBracketOpcode is a logical decision with no physical deletes.
const RetireV4SourceBracketOpcode byte = 0x67
