package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func proposeAdoptionRecoveryFrame(t *testing.T, process *multiEnablementProcess, frame []byte, err error) any {
	t.Helper()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	owned, finish, err := process.domain.OperationAdmission(ctx, 1, kv.AdmissionMaintenance)
	require.NoError(t, err)
	result, err := process.shard.Proposer().Propose(owned, frame)
	err = finish(err)
	require.NoError(t, err)
	if verdict, ok := result.Response.(error); ok {
		require.NoError(t, verdict)
	}
	return result.Response
}

// Native voters replicate the typed store controls and restore their real
// snapshots. The attestation fixture is synthetic; catalog production and
// routing of a complete move-back are covered separately in adapter tests.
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
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	proof := &pb.MigrationOwnershipProof{Generation: "0123456789abcdef0123456789abcdef", LocalGroupId: 1, OwnerGroupId: 1,
		CatalogVersion: 1, RouteId: 1, RouteStart: []byte("p"), RouteEnd: []byte("q"), WriteFloorKnown: true,
		MinWriteTsExclusive: before.TS, SourceTrackerVersion: 1, DescriptorHash: bytes.Repeat([]byte{1}, 32),
		Role: pb.MigrationOwnershipRole_MIGRATION_OWNERSHIP_ROLE_OWNER}
	frame, err = kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 11,
		Mode:                      pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_SOURCE_OWNERSHIP_ACQUIRE,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration, Ownership: proof})
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	frame, err = kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 11,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, RangeStart: key, RangeEnd: []byte("protected-kez"),
		MaxCommitTs: before.TS, MaxVersions: 1, RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration,
		ExpectedSourceGroupId: 1})
	retirement, ok := proposeAdoptionRecoveryFrame(t, leader, frame, err).(store.CleanupVersionsResult)
	require.True(t, ok)
	require.NotEmpty(t, retirement.RetirementID)
	frame, err = kv.MarshalTargetStagedReadinessCommand(&pb.TargetStagedReadinessRequest{JobId: 12, MigrationJobId: 12,
		Armed: true, RouteStart: []byte("p"), RouteEnd: []byte("q"), ExpectedCutoverVersion: 2, MinWriteTsExclusive: before.TS + 1})
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	proof.CatalogVersion, proof.Staged, proof.SourceTrackerVersion = 2, true, 0
	proof.MinWriteTsExclusive = before.TS + 1
	frame, err = kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 12,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_ACQUIRE, RequireConfigurationIndex: true,
		ExpectedConfigurationIndex: configuration, Ownership: proof})
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	frame, err = kv.MarshalMigrationImportCommand(&pb.ImportRangeVersionsRequest{JobId: 12, BatchSeq: 1,
		Versions: []*pb.MVCCVersion{{Key: key, CommitTs: before.TS, Value: before.Value, ExpireAt: before.ExpireAt}}})
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	frame, err = kv.MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: 12})
	proposeAdoptionRecoveryFrame(t, leader, frame, err)
	assertRecoveredAdoption(t, processes, before, retirement.RetirementID)
	for _, process := range processes {
		require.Eventually(t, func() bool {
			return process.runtime.Engine.Status().LastSnapshotIndex >= process.runtime.Engine.Status().AppliedIndex
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	}
	multiEnablementStop(t, processes)
	processes = multiEnablementStart(t, base, identities, true)
	assertRecoveredAdoption(t, processes, before, retirement.RetirementID)
}

func assertRecoveredAdoption(t *testing.T, processes []*multiEnablementProcess, before store.VersionedValue, id string) {
	t.Helper()
	for _, process := range processes {
		require.Eventually(t, func() bool {
			value, err := store.GetVersionAt(t.Context(), process.runtime.Store, []byte("protected-key"), ^uint64(0))
			return err == nil && bytes.Equal(value.Value, before.Value) && value.TS == before.TS && value.ExpireAt == before.ExpireAt
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
		retirement, ok := process.runtime.Store.(store.VersionRetirementStore)
		require.True(t, ok)
		require.NoError(t, retirement.VersionAdoptionReady(t.Context()))
		gc, err := retirement.ReclaimVersionRetirement(t.Context(), 11, id)
		require.NoError(t, err)
		require.True(t, gc.Done, "old predecessors may be collected, but the adopted head must survive")
		value, err := store.GetVersionAt(t.Context(), process.runtime.Store, []byte("protected-key"), ^uint64(0))
		require.NoError(t, err)
		require.Equal(t, before, value)
	}
}
