package server

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func liveV4DistributionServer(p *multiEnablementProcess, routes *distribution.Engine, tracker *kv.ActiveTimestampTracker) *adapter.DistributionServer {
	group := p.runtime.Spec.ID
	runtimes := []*clusterbootstrap.GroupRuntime{p.runtime}
	return adapter.NewDistributionServer(routes, distributionCatalogStoreForGroup(runtimes, group),
		adapter.WithDistributionCoordinator(clusterbootstrap.NewStartupGatedCoordinator(p.coordinate, p.gate)),
		adapter.WithDistributionActiveTimestampTracker(tracker), adapter.WithDistributionKnownRaftGroups(group),
		adapter.WithV4Participants(migrationV4Participants(runtimes, map[uint64]*kv.ShardGroup{group: p.shard})))
}

func TestProtectedV11ActivationThreeVoters(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base, dir := t.TempDir(), t.TempDir()
	members := multiEnablementIdentities(t, base)
	initial := startVersionCASStressCluster(t, base, members)
	leader := multiEnablementLeader(t, initial)
	id := raftbootstrap.Identity{Group: leader.runtime.Spec.ID, Cluster: leader.runtime.BootstrapPeerConfig.Local.Cluster}
	metadata := requireRestartType[kv.BootstrapMetadataReader](t, leader.runtime.Store)
	manifest, err := kv.ReadActivationManifest(t.Context(), metadata, id)
	require.NoError(t, err)
	baseline, err := raftbootstrap.MarshalBaselineManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "group-1.baseline"), baseline, 0o600))
	multiEnablementStop(t, initial)

	trust := mvccActivationTrust{Group: id.Group, Lineage: id.Cluster, Members: make(map[uint64][]byte)}
	var voters []uint64
	for _, m := range members {
		trust.Members[m.raw.Local] = requireRestartType[ed25519.PublicKey](t, learnerTestSigningKey(t, m).Public())
		voters = append(voters, m.raw.Local)
		m.enableV4Distribution = true
	}
	writeMVCCActivationTestJSON(t, dir, "group-1.trust.json", trust)
	t.Setenv(mvccActivationDirEnv, dir)
	t.Setenv(mvccProtectedBaselineDirEnv, dir)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	fleet := multiEnablementStart(t, base, members, true)
	defer multiEnablementStop(t, fleet)
	require.Len(t, fleet, 3)
	for _, p := range fleet {
		require.Eventually(t, p.runtime.PublicReady, bootstrapE2EWaitTimeout, 10*time.Millisecond)
		active, err := kv.MigrationVersionAdoptionEnabled(t.Context(), p.runtime.Store)
		require.NoError(t, err)
		require.True(t, active)
		require.ErrorIs(t, requireRestartType[liveV4ActivationReader](t, p.runtime.Store).
			CheckV4SplitActivation(t.Context(), id), store.ErrNotSupported)
	}
	leader = multiEnablementLeader(t, fleet)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	native := requireRestartType[interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	}](t, leader.runtime.Engine)
	conf, _, ready := native.NativeConfigurationSnapshot()
	require.True(t, ready)
	require.ElementsMatch(t, voters, conf.Voters)
	require.Empty(t, conf.Learners)

	cmd := kv.MVCCActivationCommand{Group: id.Group, Lineage: id.Cluster, Configuration: conf}
	writeMVCCActivationTestJSON(t, dir, "group-1.request.json", cmd)
	signLiveV4Approvals(t, dir, members, false)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		done, err := submitMVCCActivation(ctx, leader.runtime, leader.shard.Proposer(), dir, &trust)
		require.NoError(check, err)
		require.True(check, done)
	}, bootstrapE2EWaitTimeout, 100*time.Millisecond)
	logical, exists, err := requireRestartType[store.MVCCActivationStore](t, leader.runtime.Store).ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, exists)

	owned, op, err := leader.domain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	fence, err := leader.distributionServer.AcquireV4ActivationFence(owned)
	require.NoError(t, err)
	catalogIndex, err := leader.shard.MigrationAppliedBarrier(owned)
	require.NoError(t, err)
	require.NoError(t, op.Finish())
	for _, p := range fleet {
		require.Eventually(t, func() bool {
			raw, err := p.runtime.Store.GetAt(ctx, distribution.CatalogV4ActivationFenceKey(), p.runtime.Store.LastCommitTS())
			return err == nil && sha256.Sum256(raw) == fence
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond, "catalog fence on %s", p.runtime.Spec.Address)
	}
	catalog := distributionCatalogStoreForGroup([]*clusterbootstrap.GroupRuntime{leader.runtime}, id.Group)
	jobs, err := catalog.ListSplitJobs(ctx)
	require.NoError(t, err)
	require.Empty(t, jobs)
	applied, known, err := requireRestartType[interface {
		LastAppliedIndex() (uint64, bool, error)
	}](t, leader.runtime.Store).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	require.GreaterOrEqual(t, applied, catalogIndex)
	inventory := store.MigrationDrainInventory{Group: id.Group, Lineage: id.Cluster, Index: applied + 1,
		CatalogIndex: catalogIndex, FenceDigest: fence, Jobs: []store.MigrationDrainJob{}}
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	conf, _, ready = native.NativeConfigurationSnapshot()
	require.True(t, ready)
	require.ElementsMatch(t, voters, conf.Voters)
	req := kv.RouteDrainRequest{Inventory: inventory, Activation: kv.RouteScopedMigrationActivation{
		Group: id.Group, Lineage: id.Cluster, Configuration: conf, Attempt: attempt, DrainFence: fence,
		LogicalActivation: logical, Manifest: kv.RouteScopedMigrationManifest(),
	}}
	writeMVCCActivationTestJSON(t, dir, "group-1.route-v4.json", req)
	signLiveV4Approvals(t, dir, members, true)
	require.NoError(t, readMVCCActivationArtifact(dir, id.Group, "route-v4", &req))
	require.NoError(t, trust.verifyRouteScopedApprovals(req.Activation, conf, attempt, logical))
	_, err = submitRouteRequest(ctx, leader.runtime, leader.shard.Proposer(), dir, &trust)
	require.NoError(t, err)
	for _, p := range fleet {
		local := requireRestartType[liveV4ActivationReader](t, p.runtime.Store)
		// This reads the local activation record and requires DedicatedControl.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.NoError(c, local.CheckV4SplitActivation(t.Context(), id))
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond, "V11 dedicated control on %s", p.runtime.Spec.Address)
	}
	_, reader, err := migrationV4Participants([]*clusterbootstrap.GroupRuntime{leader.runtime},
		map[uint64]*kv.ShardGroup{id.Group: leader.shard})(id.Group)
	require.NoError(t, err)
	participant := requireRestartType[appliedV4Participant](t, reader)
	index, err := v4RootBarrier(leader.runtime, leader.shard)(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, index, catalogIndex)
	require.Error(t, participant.CheckV4ActivationFence(owned, id, fence))
	require.NoError(t, participant.CheckV4ActivationFence(ctx, id, fence))
	fence[0] ^= 1
	require.ErrorIs(t, participant.CheckV4ActivationFence(ctx, id, fence), store.ErrMigrationDrainEvidenceUnavailable)
	checkLiveV4History(t, fleet, leader, conf)
}

func checkLiveV4History(t *testing.T, fleet []*multiEnablementProcess, leader *multiEnablementProcess, conf raftengine.NativeConfiguration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	reader := requireRestartType[interface {
		V4HistoryActivation(context.Context) (store.MVCCActivation, bool, error)
	}](t, leader.runtime.Store)
	a, active, err := reader.V4HistoryActivation(ctx)
	require.NoError(t, err)
	require.True(t, active)
	h := store.MVCCHistoryHold{ConfigurationIndex: conf.Index, Start: []byte("m"), End: []byte("z"),
		Source: store.MigrationCaptureIdentity{JobID: 1, SourceGroupID: a.Group, Generation: 1, Index: a.Index, Lineage: a.EntryDigest}}
	h.PrepareIndex = proposeLiveV4History(t, ctx, leader, kv.MVCCHistoryHoldCommand{Hold: h, Phase: store.MVCCHistoryPrepare})
	var acks []kv.MVCCHistoryAcknowledgment
	var floor uint64 = 1
	for _, member := range fleet {
		marks := waitLiveV4History(t, ctx, member, h)
		floor = max(floor, marks.Committed, marks.Pending)
		acks = append(acks, kv.MVCCHistoryAcknowledgment{PrepareIndex: h.PrepareIndex, Replica: member.runtime.BootstrapPeerConfig.Local.Member, Watermarks: marks})
	}
	slices.SortFunc(acks, func(a, b kv.MVCCHistoryAcknowledgment) int { return cmp.Compare(a.Replica, b.Replica) })
	h.Floor = floor
	proposeLiveV4History(t, ctx, leader, kv.MVCCHistoryHoldCommand{Hold: h, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: floor, Acknowledgments: acks, V4Activation: &a})
	for _, member := range fleet {
		require.Equal(t, store.MVCCHistoryWatermarks{Committed: floor}, waitLiveV4History(t, ctx, member, h))
	}
}

func waitLiveV4History(t *testing.T, ctx context.Context, member *multiEnablementProcess, want store.MVCCHistoryHold) store.MVCCHistoryWatermarks {
	t.Helper()
	reader := requireRestartType[store.MVCCHistoryRetainer](t, member.runtime.Store)
	var marks store.MVCCHistoryWatermarks
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		got, m, held, err := reader.ReadMVCCHistoryHold(ctx)
		require.NoError(check, err)
		require.True(check, held)
		require.Equal(check, want, got)
		marks = m
	}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	return marks
}

func proposeLiveV4History(t *testing.T, ctx context.Context, leader *multiEnablementProcess, cmd kv.MVCCHistoryHoldCommand) uint64 {
	t.Helper()
	raw, err := kv.MarshalMVCCHistoryHold(cmd)
	require.NoError(t, err)
	require.Equal(t, cmd.V4Activation != nil, raftengine.RequiresVersionCASProof(raw))
	owned, op, err := leader.domain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	if cmd.V4Activation != nil {
		owned, err = leader.runtime.VersionCASAdmission(raftengine.WithRoutePreflight(owned))
		require.NoError(t, err)
	}
	result, err := leader.shard.Proposer().Propose(owned, raw)
	require.NoError(t, err)
	require.NoError(t, op.Finish())
	require.NotNil(t, result)
	require.IsType(t, store.MVCCHistoryWatermarks{}, result.Response, "%+v", result.Response)
	return result.CommitIndex
}

type liveV4ActivationReader interface {
	CheckV4SplitActivation(context.Context, raftbootstrap.Identity) error
}

func signLiveV4Approvals(t *testing.T, dir string, members []*multiEnablementIdentity, route bool) {
	t.Helper()
	name := "group-1.request.json"
	flags := []string{"sign-mvcc-activation", "--activation-dir", dir, "--group", "1", "--legacy-history-drained"}
	if route {
		name = "group-1.route-v4.json"
		flags = append(flags, "--route-v4")
	}
	for _, m := range members {
		var signed bytes.Buffer
		args := append(slices.Clone(flags), "--raft-id", m.id, "--signing-key", m.raw.Key)
		handled, err := DispatchMVCCMigration(args, &signed, io.Discard)
		require.True(t, handled)
		require.NoError(t, err, "offline approval from %s", m.id)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), signed.Bytes(), 0o600))
	}
}
