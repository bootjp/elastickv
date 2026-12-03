package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/stretchr/testify/require"
)

func TestProposalCancellationBeforePendingRegistration(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		name := "sync"
		if pipeline {
			name = "pipeline"
		}
		t.Run(name, func(t *testing.T) {
			e, admission := newProposalTurnEngine(t)
			if pipeline {
				e.storagePipeline = newPipelineAdmissionFixture(t).storagePipeline
			}
			parent, operation, err := admission.Begin(t.Context(), raftadmission.Data)
			require.NoError(t, err)
			defer operation.CancelAndJoin()
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			observed := &readTurnObservedContext{Context: ctx, checked: make(chan struct{})}
			result := make(chan error, 1)
			go func() { _, callErr := e.Propose(observed, []byte("data-probe")); result <- callErr }()
			request := <-e.proposeCh
			observed.armed.Store(true)
			e.mu.Lock()
			ownerDone := make(chan struct{})
			go func() { e.handleProposal(request); close(ownerDone) }()
			<-observed.checked
			cancel()
			callerErr := <-result
			e.mu.Unlock()
			<-ownerDone
			require.ErrorIs(t, callerErr, context.Canceled)
			require.NotContains(t, e.pendingProposals, request.id)
			require.False(t, e.rawNode.HasReady(), "canceled registration cannot issue a proposal")
			if pipeline {
				bytes, items := e.storagePipeline.proposalBudget.usage()
				require.Zero(t, bytes)
				require.Zero(t, items)
			}
		})
	}
}
