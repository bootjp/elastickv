package raftadmission

import (
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestWaitingLearnerAdmitsOnlyItsCatchupGeneration(t *testing.T) {
	t.Parallel()
	admission, err := New(Config{
		Cluster: raftbootstrap.UUID{1}, DefaultGroup: 1, Groups: []uint64{1},
		ValidatePayload: func(Kind, uint64, []byte) error { return ErrClosed },
	})
	require.NoError(t, err)
	t.Cleanup(admission.Close)
	require.NoError(t, admission.WithNative(t.Context(), 1, func(scope raftengine.NativeScope) error {
		scope.Observe(raftengine.NativeState{Role: raftengine.StateFollower})
		return nil
	}))
	ticket, err := admission.Ticket(1)
	require.NoError(t, err)
	var generation uint64
	require.NoError(t, admission.PublishWaitingLearnerWith(ticket, func(stage peersession.Stage, next uint64) (func(), error) {
		require.Equal(t, peersession.IdentityReady, stage)
		generation = next
		return nil, nil
	}))
	require.Equal(t, peersession.Reconciling, admission.Stage(1))
	check := func(operation raftengine.NativeOperation, generation uint64) error {
		return admission.WithNative(t.Context(), 1, func(scope raftengine.NativeScope) error {
			return scope.Check(t.Context(), raftengine.NativeRequest{Operation: operation, SessionGeneration: generation})
		})
	}
	require.NoError(t, check(raftengine.NativeLearnerCatchupStep, generation))
	require.ErrorIs(t, check(raftengine.NativePeerStep, generation), ErrStale)
	require.ErrorIs(t, check(raftengine.NativeLearnerCatchupStep, generation-1), ErrStale)
	admission.Suspend(1)
	require.ErrorIs(t, check(raftengine.NativeLearnerCatchupStep, generation), ErrStale)
}
