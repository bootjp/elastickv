package migrationv4

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// RetirementReference identifies the source slot and retains the original
// canonical request for exact retries and replicated receipt verification.
type RetirementReference struct {
	SourceGroupID, JobID, BracketID uint64
	SourceLineage, Canonical        []byte
}

type RetirementResult struct {
	RetirementID string
	Epoch        uint64
}

func (r *RetirementReference) SlotID() string {
	slot := fmt.Appendf(nil, "v4-source/%x/%d/%d/%d", r.SourceLineage, r.SourceGroupID, r.JobID, r.BracketID)
	digest := sha256.Sum256(slot)
	return hex.EncodeToString(digest[:])
}
