package etcd

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

type attemptProposalValidator interface {
	ValidateAttemptProposal(context.Context, uint64, []byte, func() *raftengine.NativeConfiguration) error
}

func (e *Engine) authorizeGroupProposal(req proposalRequest) error {
	if err := e.authorizeTTLInlineMarkerProposal(req); err != nil {
		return err
	}
	validator, ok := e.fsm.(attemptProposalValidator)
	data := req.payload
	if e.raftCipher != nil {
		if plain, err := unwrapRaftPayload(e.raftCipher, data); err == nil {
			data = plain
		}
	}
	if err := e.authorizeReceiptWire(data, ok); err != nil {
		return err
	}
	if !ok {
		return nil
	}
	return errors.WithStack(validator.ValidateAttemptProposal(req.ctx, e.groupID, data, func() *raftengine.NativeConfiguration {
		if e.rawNode == nil || e.nativeConfigurationIndex == 0 || !e.proposalConfigurationMatches(e.nativeConfigurationIndex) || e.ttlInlineSnapshotPending() {
			return nil
		}
		return e.captureApplyNativeConfiguration()
	}))
}

func (e *Engine) AttemptGroupID() uint64 { return e.groupID }

func (e *Engine) authorizeReceiptWire(data []byte, hasValidator bool) error {
	if !raftengine.IsDynamoReceiptFrame(data) {
		return nil
	}
	if !hasValidator || !e.RequiresDynamoItemReceipts() {
		return errors.WithStack(errReceiptWire)
	}
	if !raftengine.IsDynamoItemFrame(data) && e.protectedLearnerCandidate != nil {
		// Do not put a new capability between a protected learner
		// reservation and its corresponding configuration change.
		if _, err := e.protectedLearnerProposalSlot(); err != nil {
			return errors.Join(errReceiptWire, err)
		}
	}
	return nil
}
