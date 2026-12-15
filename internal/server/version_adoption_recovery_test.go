package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func proposeAdoptionRecoveryFrame(t *testing.T, process *multiEnablementProcess, frame []byte) (*raftengine.ProposalResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	owned, finish, err := process.domain.OperationAdmission(ctx, 1, kv.AdmissionMaintenance)
	require.NoError(t, err)
	result, err := process.shard.Proposer().Propose(owned, frame)
	return result, finish(err)
}

// Native admission fences new version cleanup. Previously adopted versions
// are exercised by the store's snapshot restore and retirement GC tests.
func TestVersionAdoptionNativeVotersColdRestart(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	identities := multiEnablementIdentities(t, base)
	processes := startVersionCASStressCluster(t, base, identities)
	defer func() { multiEnablementStop(t, processes) }()
	leader := multiEnablementLeader(t, processes)
	key := []byte("protected-key")
	before, err := store.GetVersionAt(t.Context(), leader.runtime.Store, key, ^uint64(0))
	require.NoError(t, err)
	configuration := leader.runtime.Engine.Status().ConfigurationIndex
	frame, err := kv.MarshalTargetStagedReadinessCommand(&pb.TargetStagedReadinessRequest{
		JobId: 11, MigrationJobId: 11, Armed: true, TrackWrites: true, RouteStart: []byte("p"), RouteEnd: []byte("q"),
		ExpectedCutoverVersion: 1, MinWriteTsExclusive: before.TS, RetentionPinTs: 1,
	})
	require.NoError(t, err)
	result, err := proposeAdoptionRecoveryFrame(t, leader, frame)
	require.NoError(t, err)
	require.Nil(t, result.Response)
	proof := &pb.MigrationOwnershipProof{Generation: "0123456789abcdef0123456789abcdef", LocalGroupId: 1, OwnerGroupId: 1,
		CatalogVersion: 1, RouteId: 1, RouteStart: []byte("p"), RouteEnd: []byte("q"), WriteFloorKnown: true,
		MinWriteTsExclusive: before.TS, SourceTrackerVersion: 1, DescriptorHash: bytes.Repeat([]byte{1}, 32),
		Role: pb.MigrationOwnershipRole_MIGRATION_OWNERSHIP_ROLE_OWNER}
	frame, err = kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 11,
		Mode:                      pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_SOURCE_OWNERSHIP_ACQUIRE,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration, Ownership: proof})
	require.NoError(t, err)
	result, err = proposeAdoptionRecoveryFrame(t, leader, frame)
	require.NoError(t, err)
	require.Equal(t, store.CleanupVersionsResult{Done: true}, result.Response)
	ownershipIndex := result.CommitIndex
	frame, err = kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 11,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, RangeStart: key, RangeEnd: []byte("protected-kez"),
		MaxCommitTs: before.TS, MaxVersions: 1, RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration,
		ExpectedSourceGroupId: 1})
	require.NoError(t, err)
	result, err = proposeAdoptionRecoveryFrame(t, leader, frame)
	require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
	require.Nil(t, result)
	for _, process := range processes {
		require.Eventually(t, func() bool {
			return process.runtime.Engine.Status().LastSnapshotIndex >= ownershipIndex
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	}
	assertSourceVersion := func() {
		t.Helper()
		for _, process := range processes {
			retirement := requireRestartType[store.VersionRetirementStore](t, process.runtime.Store)
			require.NoError(t, retirement.VersionAdoptionReady(t.Context()))
			value, err := store.GetVersionAt(t.Context(), process.runtime.Store, key, ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, before, value)
		}
	}
	assertSourceVersion()
	multiEnablementStop(t, processes)
	processes = multiEnablementStart(t, base, identities, true)
	assertSourceVersion()
}
