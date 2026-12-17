package store

import "github.com/cockroachdb/errors"

// V4TransferHolds returns detached hold ranges only after checking both
// receipts, including evidence that is committed indirectly by PairDigest.
// The coordinator must still revalidate the catalog and the indexed apply cut.
func (d V4PrepareDecision) V4TransferHolds(source, target V4PreparedCut, floor, lockBracket uint64) (MVCCHistoryHold, MVCCHistoryHold, error) {
	var empty MVCCHistoryHold
	if err := source.VerifyV4SourcePartition(d, floor); err != nil {
		return empty, empty, err
	}
	digest, err := V4PreparedPairDigest(source, target, d.JobID, d.Attempt)
	if err != nil || digest != d.PairDigest || !confirmedV4TransferPair(source.participant.receipt.Prepare, target.participant.receipt.Prepare, lockBracket) {
		return empty, empty, errors.Join(errV4ParticipantEvidence, err)
	}
	return source.recoveredHold(), target.recoveredHold(), nil
}

func confirmedV4TransferPair(source, target v4ParticipantPrepare, lock uint64) bool {
	return lock != 0 && source.DrainedBracketID == lock && target.DrainedBracketID == lock &&
		source.ConfirmationIndex != 0 && target.ConfirmationIndex != 0
}
