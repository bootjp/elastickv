package server

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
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

func TestV4ParticipantRecoveryContinuesAfterFirstDeadline(t *testing.T) {
	t.Parallel()
	cut := distribution.MigrationCut{Source: distribution.RouteDescriptor{GroupID: 1}, TargetGroup: 2}
	var visited []uint64
	err := recoverV4Participants(t.Context(), cut, func(ctx context.Context, group uint64) error {
		visited = append(visited, group)
		if group == cut.Source.GroupID {
			<-ctx.Done()
			return ctx.Err()
		}
		require.NoError(t, ctx.Err(), "the next participant gets its own budget")
		_, bounded := ctx.Deadline()
		require.True(t, bounded)
		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, []uint64{1, 2}, visited)
}
