package raftengine

// ProposalTurnClassifier identifies ordinary cleartext data proposals that can
// precede the same Ready drain. Implementations must reject unknown, wrapped
// and control payloads. Classification grants no admission authority.
type ProposalTurnClassifier interface {
	IsProposalTurnPayload([]byte) bool
}
