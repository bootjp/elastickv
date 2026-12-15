package raftengine

// Neither legacy promotion format carries a complete V4 bracket seal.
const (
	MigrationPromoteFrameOpcode byte = 0x0b
	MVCCPromotionFrameOpcode    byte = 0x5e
)

// MigrationCleanupFrameOpcode prefixes replicated cleanup controls. Keep this
// shared with the FSM and native proposal admission.
const MigrationCleanupFrameOpcode byte = 0x0d

// MVCCHistoryFrameOpcode multiplexes holds, exact cleanup and reclamation.
const MVCCHistoryFrameOpcode byte = 0x60

// RetireV4SourceBracketOpcode is a logical decision with no physical deletes.
const RetireV4SourceBracketOpcode byte = 0x67
