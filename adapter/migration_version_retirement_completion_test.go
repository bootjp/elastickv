package adapter

import (
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationRetirementCompletionIncludesLearnersAndRevalidatesRoster(t *testing.T) {
	learnerReady := false
	configuration := uint64(9)
	var probed []string
	peer := func(id string, ready func() bool) SplitMigrationVoter {
		return SplitMigrationVoter{ID: id, Address: id + ":1", Client: &splitMigrationClientStub{probeFn: func(req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
			probed = append(probed, id)
			require.Equal(t, pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_RECLAIM_RETIRED_VERSIONS, req.GetKind())
			require.Equal(t, "committed-retirement", req.GetRetirementId())
			require.Equal(t, uint64(11), req.GetJobId())
			return &pb.ProbeMigrationStateResponse{Ready: ready(), AppliedConfigurationIndex: 9}, nil
		}}}
	}
	members := []SplitMigrationVoter{peer("voter", func() bool { return true }), peer("learner", func() bool { return learnerReady })}
	reads := 0
	changeRoster := false
	s := &DistributionServer{splitApplyMemberFactory: func(context.Context, uint64) (SplitMigrationApplyMemberSnapshot, error) {
		reads++
		if changeRoster && reads > 1 {
			configuration++
		}
		return SplitMigrationApplyMemberSnapshot{ConfigurationIndex: configuration, Members: members}, nil
	}}
	err := s.confirmMigrationRetirement(t.Context(), 1, 11, 9, "committed-retirement")
	require.ErrorIs(t, err, errSplitMigrationVoterBarrierIncomplete)
	require.ElementsMatch(t, []string{"voter", "learner"}, probed)
	learnerReady = true
	require.NoError(t, s.confirmMigrationRetirement(t.Context(), 1, 11, 9, "committed-retirement"))
	reads, changeRoster = 0, true
	require.ErrorContains(t, s.confirmMigrationRetirement(t.Context(), 1, 11, 9, "committed-retirement"), "configuration changed")
}

type reclaimProbeStore struct {
	store.MVCCStore
	store.VersionRetirementStore
	calls int
	after func()
}

func (s *reclaimProbeStore) ReclaimVersionRetirement(context.Context, uint64, string) (store.CleanupVersionsResult, error) {
	s.calls++
	if s.after != nil {
		s.after()
	}
	return store.CleanupVersionsResult{Done: true}, nil
}

func TestMigrationRetirementProbeRejectsWrongAndChangingConfiguration(t *testing.T) {
	st := &reclaimProbeStore{MVCCStore: store.NewMVCCStore()}
	i := NewInternalWithEngine(nil, migrationConfigurationLeader{index: 9}, nil, nil, WithInternalStore(st))
	req := &pb.ProbeMigrationStateRequest{JobId: 11, RetirementId: "retirement",
		Kind:                      pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_RECLAIM_RETIRED_VERSIONS,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 8}
	resp, err := i.ProbeMigrationState(t.Context(), req)
	require.NoError(t, err)
	require.False(t, resp.GetReady())
	require.Zero(t, st.calls)
	req.ExpectedConfigurationIndex = 9
	st.after = func() { i.leader = migrationConfigurationLeader{index: 10} }
	resp, err = i.ProbeMigrationState(t.Context(), req)
	require.NoError(t, err)
	require.False(t, resp.GetReady())
	require.Equal(t, 1, st.calls)
	st.after = nil
	req.ExpectedConfigurationIndex = 10
	resp, err = i.ProbeMigrationState(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetReady())
}
