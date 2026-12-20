package server

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

func TestV4CatalogProposalDistinguishesRejectionFromUncertainResult(t *testing.T) {
	t.Parallel()
	command := raftbootstrap.GuardedCommand{OperationID: raftbootstrap.OperationID{1}}
	rejected := &raftengine.ProposalResult{Response: raftbootstrap.GuardedReceipt{
		OperationID: command.OperationID, Verdict: raftbootstrap.GuardedReceiptRejectedCatalogState,
	}}
	err := checkV4CatalogProposalResult(command, rejected, nil)
	require.ErrorIs(t, err, errV4CatalogRejected)
	require.NotErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)

	err = checkV4CatalogProposalResult(command, nil, raftengine.ErrLeadershipLost)
	require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
	require.NotErrorIs(t, err, errV4CatalogRejected)

	err = checkV4CatalogProposalResult(command, nil, raftengine.ErrNativeAdmissionDenied)
	require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
	require.NotErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
}
