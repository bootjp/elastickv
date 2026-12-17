package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type v4HistoryTestStore struct {
	failingHistoryRetainer
	policy                []byte
	pin                   uint64
	policyReads, confirms int
	index                 uint64
	hold                  store.MVCCHistoryHold
	activation            store.MVCCActivation
	roster                raftbootstrap.Digest
}

func (s *v4HistoryTestStore) ReadRaftControlMetadata(context.Context, []byte) ([]byte, error) {
	s.policyReads++
	return s.policy, nil
}

func (s *v4HistoryTestStore) MigrationTargetReadinessStates(context.Context) ([]store.TargetStagedReadinessState, error) {
	return []store.TargetStagedReadinessState{{Armed: true, RetentionPinTS: s.pin}}, nil
}

func (s *v4HistoryTestStore) ConfirmV4HistoryHold(_ context.Context, index uint64, h store.MVCCHistoryHold, a store.MVCCActivation, roster raftbootstrap.Digest) (store.MVCCHistoryWatermarks, error) {
	s.confirms++
	s.index, s.hold, s.activation, s.roster = index, h, a, roster
	return store.MVCCHistoryWatermarks{Committed: h.Floor}, nil
}

func TestV4HistoryConfirm(t *testing.T) {
	ctx := t.Context()
	policy := guardedNewPolicy()
	policy.Version = raftbootstrap.PolicyRouteVersion
	s := &v4HistoryTestStore{}
	var err error
	s.policy, err = raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	member := policy.Configuration.Members[0]
	conf := raftengine.NativeConfiguration{Index: policy.Configuration.Index, Voters: []uint64{member.ID},
		Members: []raftengine.NativeConfigurationMember{{ID: member.ID, Address: member.Address}}}
	f := &kvFSM{store: s, raftBootstrapIdentity: policy.Identity, shardGroupID: policy.Identity.Group,
		pendingNativeConfiguration: &conf, pendingApplyIdx: 12,
		mvccActivationAuthorizer: func(context.Context, MVCCActivationCommand) error { return nil }}
	cmd := MVCCHistoryHoldCommand{Phase: store.MVCCHistoryConfirm, OldestRequiredTS: 6,
		Hold: store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: policy.Identity.Group},
			ConfigurationIndex: conf.Index, PrepareIndex: 11, Floor: 6},
		Acknowledgments: []MVCCHistoryAcknowledgment{{Replica: member.ID, PrepareIndex: 11}}}
	apply := func(command MVCCHistoryHoldCommand) any {
		t.Helper()
		raw, err := MarshalMVCCHistoryHold(command)
		require.NoError(t, err)
		return f.applyMVCCHistory(ctx, raw[1:])
	}
	legacy, err := MarshalMVCCHistoryHold(cmd)
	require.NoError(t, err)
	require.NotContains(t, string(legacy), "V4Activation")
	require.Equal(t, store.MVCCHistoryWatermarks{}, apply(cmd))
	require.Zero(t, s.policyReads)
	require.Zero(t, s.confirms)

	cmd.V4Activation = &store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster,
		Index: 9, ConfigurationIndex: conf.Index, Term: 1, EntryDigest: [32]byte{1}}
	for _, phase := range []store.MVCCHistoryHoldPhase{store.MVCCHistoryPrepare, store.MVCCHistoryRelease} {
		invalid := cmd
		invalid.Phase = phase
		_, err := MarshalMVCCHistoryHold(invalid)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	reject := func(command MVCCHistoryHoldCommand, want error) {
		t.Helper()
		result := apply(command)
		require.NoError(t, haltApplyOf(result))
		err, ok := result.(error)
		require.True(t, ok)
		require.ErrorIs(t, err, want)
		require.Zero(t, s.confirms)
	}
	missingAck := cmd
	missingAck.Acknowledgments = nil
	reject(missingAck, store.ErrStaleMVCCHistoryHold)
	s.pin = cmd.Hold.Floor - 1
	reject(cmd, store.ErrStaleMVCCHistoryHold)
	s.pin = 0
	require.Zero(t, s.policyReads)
	conf.VotersOutgoing = []uint64{member.ID}
	reject(cmd, ErrMigrationConfigurationChanged)
	conf.VotersOutgoing = nil
	conf.Members[0].Address += "-changed"
	reject(cmd, store.ErrStaleMVCCHistoryHold)
	conf.Members[0].Address = member.Address
	reserved := guardedNewReservedPolicy(t)
	reserved.Version = raftbootstrap.PolicyRouteVersion
	s.policy, err = raftbootstrap.MarshalPolicyRecord(reserved)
	require.NoError(t, err)
	reject(cmd, store.ErrStaleMVCCHistoryHold)

	s.policy, err = raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.Equal(t, store.MVCCHistoryWatermarks{Committed: cmd.Hold.Floor}, apply(cmd))
	digest, err := raftbootstrap.ConfigurationDigest(policy.Configuration)
	require.NoError(t, err)
	require.Equal(t, 1, s.confirms)
	require.Equal(t, digest, s.roster)
	require.Equal(t, f.pendingApplyIdx, s.index)
	require.Equal(t, cmd.Hold, s.hold)
	require.Equal(t, *cmd.V4Activation, s.activation)
}
