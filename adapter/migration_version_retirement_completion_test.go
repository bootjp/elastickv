package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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
			require.EqualValues(t, 1, req.GetRetirementReclaimProtocolVersion())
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

func TestMigrationRetirementProbeRequiresProtocolOnWire(t *testing.T) {
	t.Parallel()
	st := &reclaimProbeStore{MVCCStore: store.NewMVCCStore()}
	i := NewInternalWithEngine(nil, migrationConfigurationLeader{index: 9}, nil, nil, WithInternalStore(st))
	// Kind 12 and field 26 carry the reclaim request.
	reclaim := []byte{0x08, 11, 0x10, 12, 0x78, 1, 0x80, 1, 9, 0xd2, 1, 2, '{', '}'}
	for _, tc := range []struct {
		name   string
		marker []byte
		ready  bool
	}{
		{name: "missing marker"},
		{name: "forged marker with wrong wire type", marker: []byte{0xda, 1, 1, 1}},
		{name: "unsupported marker", marker: []byte{0xd8, 1, 2}},
		{name: "current reclaim", marker: []byte{0xd8, 1, 1}, ready: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req pb.ProbeMigrationStateRequest
			require.NoError(t, proto.Unmarshal(append(reclaim, tc.marker...), &req))
			require.Equal(t, "{}", req.GetRetirementId())
			before := st.calls
			resp, err := i.ProbeMigrationState(t.Context(), &req)
			require.NoError(t, err)
			require.Equal(t, tc.ready, resp.GetReady())
			if tc.ready {
				before++
			}
			require.Equal(t, before, st.calls)
		})
	}
}

func TestMigrationRetirementProbeRejectsWrongAndChangingConfiguration(t *testing.T) {
	st := &reclaimProbeStore{MVCCStore: store.NewMVCCStore()}
	i := NewInternalWithEngine(nil, migrationConfigurationLeader{index: 9}, nil, nil, WithInternalStore(st))
	req := &pb.ProbeMigrationStateRequest{JobId: 11, RetirementId: "retirement",
		Kind:                      pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_RECLAIM_RETIRED_VERSIONS,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 8,
		RetirementReclaimProtocolVersion: retirementReclaimProtocolVersion}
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

func TestMigrationVersionAdoptionIgnoresLegacyProbeResponse(t *testing.T) {
	t.Parallel()
	// Old field 16 is the replica ID. Decode a response that otherwise looks
	// ready so the coordinator would proceed to ownership discovery without the marker check.
	legacy := []byte{0x08, 1, 0x20, 9, 0x80, 1, 42}
	for _, marker := range [][]byte{nil, {0xb8, 1, 2}} {
		var resp pb.ProbeMigrationStateResponse
		require.NoError(t, proto.Unmarshal(append(legacy, marker...), &resp))
		require.False(t, resp.GetVersionAdoptionActive())
		require.EqualValues(t, 42, resp.GetMvccHistoryReplica())
		client := &splitMigrationClientStub{probeFn: func(*pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
			return &resp, nil
		}}
		s := &DistributionServer{}
		err := s.prepareSplitVersionAdoption(t.Context(), distribution.SplitJob{JobID: 7}, client)
		if marker == nil {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, errSplitMigrationVoterBarrierIncomplete)
		}
		require.Empty(t, client.cleanups)
	}
}

func TestMigrationVersionAdoptionProbeSetsProtocolAfterActivation(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	proposer := &applyingMigrationProposer{fsm: kv.NewKvFSMWithHLC(st, kv.NewHLC())}
	i := NewInternalWithEngine(nil, migrationConfigurationLeader{index: 9}, nil, nil, WithInternalStore(st))
	req := &pb.ProbeMigrationStateRequest{JobId: 7, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_OWNERSHIP_CAPABILITY}
	resp, err := i.ProbeMigrationState(t.Context(), req)
	require.NoError(t, err)
	require.False(t, resp.GetVersionAdoptionActive())
	require.Zero(t, resp.GetVersionAdoptionProtocolVersion())
	result, err := proposer.Propose(t.Context(), kv.EncodeMigrationVersionIdentityActivation())
	require.NoError(t, err)
	require.Nil(t, result.Response)
	resp, err = i.ProbeMigrationState(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetVersionAdoptionActive())
	require.EqualValues(t, 1, resp.GetVersionAdoptionProtocolVersion())
	client := &splitMigrationClientStub{probeFn: func(*pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		return resp, nil
	}}
	s := &DistributionServer{}
	require.ErrorIs(t, s.prepareSplitVersionAdoption(t.Context(), distribution.SplitJob{JobID: 7}, client), errSplitMigrationVoterBarrierIncomplete)
}
