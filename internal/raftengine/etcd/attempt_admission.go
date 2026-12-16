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
	if !ok {
		return nil
	}
	data := req.payload
	if e.raftCipher != nil {
		if plain, err := unwrapRaftPayload(e.raftCipher, data); err == nil {
			data = plain
		}
	}
	return errors.WithStack(validator.ValidateAttemptProposal(req.ctx, e.groupID, data, func() *raftengine.NativeConfiguration {
		if e.rawNode == nil || e.nativeConfigurationIndex == 0 || !e.proposalConfigurationMatches(e.nativeConfigurationIndex) || e.ttlInlineSnapshotPending() {
			return nil
		}
		return e.captureApplyNativeConfiguration()
	}))
}

func (e *Engine) AttemptGroupID() uint64 { return e.groupID }
