package server

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmin"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const protectedLearnerTestControllerToken = "protected-learner-controller-e2e"

func TestProtectedMVCCLearnerCompletesThroughRuntimeTLS(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base, artifacts := t.TempDir(), t.TempDir()
	identities := multiEnablementIdentities(t, base)
	source, learner := identities[0], identities[1]
	source.raw.LearnerControllerTokenFile = filepath.Join(artifacts, "learner-controller-token")
	require.NoError(t, os.WriteFile(source.raw.LearnerControllerTokenFile, []byte(protectedLearnerTestControllerToken), 0o600))
	group := noderuntime.GroupSpec{ID: 1, Address: source.address}
	enablementLegacyCut(t, base, group)
	manifest := enablementSignedBaseline(t, source.dir, source.config, group)
	baselineSigner := *source.config
	baselineSigner.Provisions = source.config.Provisions[:1]
	activation := enablementMigrateAndCertify(t, source.dir, &baselineSigner, manifest)
	setLearnerTestActivationArtifact(t, artifacts, activation, source, learner)
	enablementStartProtected(t, base, source.configDir, group).close()
	trust := installLearnerTestTrust(t, artifacts, source, learner, manifest)
	// The recovery provision must authenticate A before a checkpoint
	// advances its selected WAL base past the activation.
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	node := enablementStartProtected(t, base, source.configDir, group)
	publishLearnerTestMVCCActivation(t, node, &trust, artifacts)
	node.close()

	sourceProvision := t.TempDir()
	require.NoError(t, provisionOfflineMVCCRecovery(t.Context(), source.dir, sourceProvision, source.id, offlineMVCCKeys{}, source.configDir))
	setLearnerTestRuntimeConfig(t, source, sourceProvision)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	leader := openProtectedLearnerTestRuntime(t, base, source, nil)
	require.Eventually(t, leader.runtime.PublicReady, enablementE2EWait, 20*time.Millisecond)
	enrollment := requestProtectedTestLearner(t, leader, learner)
	startProtectedLearnerFromEnrollment(t, base, leader, source, learner, enrollment)
}

func setLearnerTestActivationArtifact(t *testing.T, dir string, payload []byte, identities ...*multiEnablementIdentity) {
	t.Helper()
	path := filepath.Join(dir, "activation.bin")
	require.NoError(t, os.WriteFile(path, payload, 0o600))
	for _, id := range identities {
		id.raw.ActivationFile = path
		multiEnablementWriteConfig(t, id)
	}
}

func installLearnerTestTrust(t *testing.T, artifacts string, source, candidate *multiEnablementIdentity, manifest raftbootstrap.BaselineManifest) mvccActivationTrust {
	t.Helper()
	sourceKey, candidateKey := learnerTestSigningKey(t, source), learnerTestSigningKey(t, candidate)
	trust := mvccActivationTrust{Group: manifest.Identity.Group, Lineage: source.config.Local.Cluster,
		Members: map[uint64][]byte{source.raw.Local: sourceKey[ed25519.SeedSize:], candidate.raw.Local: candidateKey[ed25519.SeedSize:]}}
	writeMVCCActivationTestJSON(t, artifacts, fmt.Sprintf("group-%d.trust.json", trust.Group), trust)
	baseline, err := raftbootstrap.MarshalBaselineManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifacts, fmt.Sprintf("group-%d.baseline", trust.Group)), baseline, 0o600))
	t.Setenv(mvccActivationDirEnv, artifacts)
	t.Setenv(mvccProtectedBaselineDirEnv, artifacts)
	return trust
}

func publishLearnerTestMVCCActivation(t *testing.T, source *enablementProtectedNode, trust *mvccActivationTrust, artifacts string) {
	t.Helper()
	engine, ok := source.runtime.Engine.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	require.True(t, ok)
	configuration, _, authoritative := engine.NativeConfigurationSnapshot()
	require.True(t, authoritative)
	cmd := kv.MVCCActivationCommand{Group: trust.Group, Lineage: trust.Lineage, Configuration: configuration}
	key, ok := source.runtime.BootstrapPeerConfig.ServerTLS.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	require.True(t, ok)
	require.NoError(t, trust.addApproval(&cmd, source.runtime.BootstrapPeerConfig.Local.Member, key))
	writeMVCCActivationTestJSON(t, artifacts, fmt.Sprintf("group-%d.request.json", trust.Group), cmd)
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	require.NoError(t, watchMVCCActivation(ctx, source.runtime, source.runtime.Engine, artifacts))
}

func learnerTestSigningKey(t *testing.T, id *multiEnablementIdentity) ed25519.PrivateKey {
	t.Helper()
	key, ok := id.config.ServerTLS.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	require.True(t, ok)
	return key
}

func setLearnerTestRuntimeConfig(t *testing.T, id *multiEnablementIdentity, provision string) {
	t.Helper()
	signing := t.TempDir()
	key, err := x509.MarshalPKCS8PrivateKey(learnerTestSigningKey(t, id))
	require.NoError(t, err)
	multiEnablementPEM(t, filepath.Join(signing, "group-1.pem"), "PRIVATE KEY", key)
	t.Setenv(mvccRaftPeerAuthEnv, "1")
	t.Setenv(mvccLearnerSigningDirEnv, signing)
	t.Setenv(mvccRecoveryProvisionDirEnv, provision)
}

func openProtectedLearnerTestRuntime(t *testing.T, base string, identity *multiEnablementIdentity, joining []raftengine.Server) *multiEnablementProcess {
	t.Helper()
	group := noderuntime.GroupSpec{ID: 1, Address: identity.address}
	bootstrap := noderuntime.BootstrapConfig{PeerConfigDir: identity.configDir, JoinAsLearner: len(joining) != 0, JoinServers: joining}
	specs, domain, err := clusterbootstrap.LoadProtectedBootstrapDomain(identity.id, base, []noderuntime.GroupSpec{group}, false, bootstrap)
	require.NoError(t, err)
	t.Cleanup(domain.Admission.Close)
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, group.ID)
	clock := kv.NewHLC()
	builder := shardGroupBuilder{raftID: identity.id, raftDir: base, factory: enablementFactory(), bootstrapCfg: bootstrap,
		clock: clock, readTracker: kv.NewActiveTimestampTracker(), routeEngine: routes, bootstrapSpecs: specs}
	runtime, shard, err := builder.build(group)
	require.NoError(t, err)
	t.Cleanup(runtime.Close)
	process := &multiEnablementProcess{runtime: runtime, shard: shard, domain: domain, served: make(chan error, 1)}
	process.ctx, process.cancel = context.WithCancel(t.Context())
	process.eg, process.ctx = errgroup.WithContext(process.ctx)
	options := append([]grpc.ServerOption{}, runtime.TransportServerOptions...)
	options = append(options, multiEnablementNetwork(t, process, routes, clock, base, identity.id)...)
	process.server = grpc.NewServer(options...)
	clusterbootstrap.RuntimeCore(runtime).RegisterGRPC(process.server)
	pb.RegisterRaftAdminServer(process.server, raftadmin.NewServer(runtime.Engine))
	pb.RegisterInternalServer(process.server, adapter.NewInternalWithEngine(nil, runtime.Engine, clock, nil,
		adapter.WithInternalAdminProposer(shard.Proposer()), adapter.WithInternalMVCCLearnerCompletion(runtime.StateMachine)))
	go func() { process.served <- process.server.Serve(identity.listener) }()
	t.Cleanup(func() { multiEnablementStop(t, []*multiEnablementProcess{process}) })
	return process
}

func requestProtectedTestLearner(t *testing.T, leader *multiEnablementProcess, learner *multiEnablementIdentity) mvccLearnerEnrollment {
	t.Helper()
	cfg := leader.runtime.BootstrapPeerConfig
	conn, err := grpc.NewClient(cfg.Local.Address, grpc.WithTransportCredentials(credentials.NewTLS(learner.config.ClientTLS)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	admin := pb.NewRaftAdminClient(conn)
	request := &pb.RaftAdminAddLearnerRequest{
		Id: learner.id, Address: learner.address, PreviousIndex: leader.runtime.Engine.Status().ConfigurationIndex,
	}
	peerContext := metadata.AppendToOutgoingContext(ctx, clusterbootstrap.BootstrapControlHeader, cfg.StartupToken)
	_, err = admin.AddLearner(peerContext, request)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	controllerContext := metadata.AppendToOutgoingContext(ctx, clusterbootstrap.LearnerControllerHeader, protectedLearnerTestControllerToken)
	resp, err := admin.AddLearner(controllerContext, request)
	require.NoError(t, err)
	var enrollment mvccLearnerEnrollment
	require.NoError(t, json.Unmarshal(resp.GetMvccEnrollment(), &enrollment))
	require.Equal(t, resp.GetIndex(), enrollment.Request.AddedIndex)
	require.Equal(t, learner.raw.Local, enrollment.Request.Peer)
	return enrollment
}

func startProtectedLearnerFromEnrollment(t *testing.T, base string, leader *multiEnablementProcess,
	source, learner *multiEnablementIdentity, enrollment mvccLearnerEnrollment,
) {
	t.Helper()
	intent, present, err := raftbootstrap.NewStore(source.dir).LoadIntent()
	require.NoError(t, err)
	require.True(t, present)
	baseline, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	require.NoError(t, err)
	policy := raftbootstrap.Policy{Identity: intent.Identity, BaselineDigest: baseline, Minimum: intent.Minimum, Floor: intent.Floor}
	require.NoError(t, os.MkdirAll(learner.dir, 0o700))
	require.NoError(t, raftbootstrap.NewStore(learner.dir).RepairRequired(intent, raftbootstrap.Evidence{
		Identity: &intent.Identity, BaselineDigest: &baseline, Policy: &policy,
	}))
	provision := t.TempDir()
	setLearnerTestRuntimeConfig(t, learner, provision)
	require.NoError(t, provisionMVCCLearnerEnrollment(learner.dir, provision, learner.id, learner.address, learner.configDir, enrollment))
	member := openProtectedLearnerTestRuntime(t, base, learner, []raftengine.Server{
		{ID: source.id, Address: source.address, Suffrage: noderuntime.VoterSuffrage},
		{ID: learner.id, Address: learner.address, Suffrage: "learner"},
	})
	cache := prepareAdminConnCache(member.ctx, member.eg, true, member.runtime)
	require.NoError(t, startMVCCLearnerCompletionWatcher(member.ctx, member.eg, member.runtime, member.shard.Proposer(),
		cache, learner.raw.Local, "learner-test-admin-token", learnerTestSigningKey(t, learner)))
	aware, ok := leader.runtime.StateMachine.(raftengine.LearnerSnapshotConfigurationAware)
	require.True(t, ok)
	require.Eventually(t, func() bool {
		requests, err := aware.PendingLearnerSnapshots(t.Context())
		return err == nil && len(requests) == 0 && member.runtime.Engine.Status().AppliedIndex >= enrollment.Request.Minimum
	}, 40*time.Second, 50*time.Millisecond, "a real protected first snapshot and completion must reach the Raft leader")
	value, err := member.runtime.Store.GetAt(t.Context(), []byte("legacy-key"), ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, "original-value", string(value))
}

func TestSignedRouteActivationPublishesDrainThroughNativeRaft(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base, artifacts := t.TempDir(), t.TempDir()
	identities := multiEnablementIdentities(t, base)
	source := identities[0]
	group := noderuntime.GroupSpec{ID: 1, Address: source.address}
	enablementLegacyCut(t, base, group)
	manifest := enablementSignedBaseline(t, source.dir, source.config, group)
	baselineSigner := *source.config
	baselineSigner.Provisions = source.config.Provisions[:1]
	baseline := enablementMigrateAndCertify(t, source.dir, &baselineSigner, manifest)
	setLearnerTestActivationArtifact(t, artifacts, baseline, source)
	enablementStartProtected(t, base, source.configDir, group).close()
	trust := installLearnerTestTrust(t, artifacts, source, identities[1], manifest)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	node := enablementStartProtected(t, base, source.configDir, group)
	publishLearnerTestMVCCActivation(t, node, &trust, artifacts)
	enableScopedActivationTestFences(t, node)
	testCommitScopedDrainActivation(t, node, trust, artifacts)
	hold := testConfirmProtectedHistory(t, node, nativeHistoryTestCut())
	node.close()
	restarted := enablementStartProtected(t, base, source.configDir, group)
	applied := restarted.runtime.Engine.Status().AppliedIndex
	policy, err := kv.LoadAppliedBootstrapPolicy(t.Context(), restarted.runtime.Store, manifest.Identity, applied)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRouteVersion, policy.Version)
	retainer, ok := restarted.runtime.Store.(store.MVCCHistoryRetainer)
	require.True(t, ok)
	recovered, _, present, err := retainer.ReadMVCCHistoryHold(t.Context())
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, hold, recovered)
}

func nativeHistoryTestCut() distribution.MigrationCut {
	return distribution.MigrationCut{JobID: 1, Version: 2, TargetGroup: 2,
		Source: distribution.RouteDescriptor{RouteID: 3, GroupID: 1, State: distribution.RouteStateWriteFenced, Start: []byte("m")}}
}

func testConfirmProtectedHistory(t *testing.T, node *enablementProtectedNode, cut distribution.MigrationCut) store.MVCCHistoryHold {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	internal := nativeV4HistoryTestInternal(node.runtime)
	hold, err := internal.PrepareV4MigrationHistory(ctx, cut, ^uint64(0), node.domain.OperationAdmission)
	require.NoError(t, err)
	require.Positive(t, hold.PrepareIndex)
	require.Positive(t, hold.Floor)
	retry, err := internal.PrepareV4MigrationHistory(ctx, cut, ^uint64(0), node.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, hold, retry)
	return hold
}

func nativeV4HistoryTestInternal(rt *clusterbootstrap.GroupRuntime) *adapter.Internal {
	return adapter.NewInternalWithEngine(nil, rt.Engine, nil, nil,
		adapter.WithInternalStore(rt.Store), adapter.WithInternalMigrationProposer(rt.Engine),
		adapter.WithInternalMigrationExportRouting(rt.Spec.ID, nil))
}

func TestProtectedV4ParticipantsConfirmHistoryThroughIndependentNativeRaft(t *testing.T) {
	artifacts := t.TempDir()
	first := stageTestV4HistoryParticipant(t, artifacts, 1)
	second := stageTestV4HistoryParticipant(t, artifacts, 2)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	source := first()
	target := second()
	cut := testReserveV4NativeCatalog(t, source, target.runtime.Spec.ID)
	sourceHold := testConfirmProtectedHistory(t, source, cut)
	targetHold := testConfirmProtectedHistory(t, target, cut)
	require.Equal(t, cut.Source.GroupID, sourceHold.Source.SourceGroupID)
	require.Equal(t, cut.TargetGroup, targetHold.Source.SourceGroupID)
	require.NotEqual(t, sourceHold.Source.Lineage, targetHold.Source.Lineage)
	targetWatermark := testV4TargetWatermark(t, target)
	internal := nativeV4HistoryTestInternal(source.runtime)
	frozen, err := internal.AdvanceV4SourcePreparation(t.Context(), cut, targetWatermark, source.domain.OperationAdmission)
	require.NoError(t, err)
	require.Positive(t, frozen.Frozen.Index)
	require.Zero(t, frozen.CutEntry.Index)
	prepared, err := internal.AdvanceV4SourcePreparation(t.Context(), cut, targetWatermark, source.domain.OperationAdmission)
	require.NoError(t, err)
	require.Greater(t, prepared.CutEntry.Index, frozen.Frozen.Index)
	require.GreaterOrEqual(t, prepared.FenceTS, targetWatermark)
	testV4TargetPreparation(t, source, target, cut, prepared, targetHold)
}

func testV4TargetPreparation(t *testing.T, sourceNode, node *enablementProtectedNode, cut distribution.MigrationCut,
	source kv.V4SourcePreparation, hold store.MVCCHistoryHold,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	rt := node.runtime
	command := kv.V4TargetPrepareCommand{Cut: cut, Source: source, Terminal: store.V4ControlCapacity{Records: 4, Bytes: 64 << 10}}
	command.Brackets = v4NativeTargetBrackets(t, rt.BootstrapPeerConfig.Local.Cluster, cut, source, hold)
	sourcePlan := nativeTestSourcePlan(t, command.Brackets, command.Terminal)
	producer := nativeV4HistoryTestInternal(sourceNode.runtime)
	testV4SourceRejectsUnservableDescriptor(t, ctx, producer, sourceNode.domain.OperationAdmission, cut, source, sourcePlan)
	prepared, err := producer.PrepareV4MigrationSource(ctx, cut, source.TargetWatermark,
		sourcePlan, sourceNode.domain.OperationAdmission)
	require.NoError(t, err)
	require.Greater(t, prepared.PrepareEntry.Index, source.CutEntry.Index)
	sourceRetry, err := producer.PrepareV4MigrationSource(ctx, cut, source.TargetWatermark,
		sourcePlan, sourceNode.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, prepared, sourceRetry)
	command.Source = prepared
	internal := nativeV4HistoryTestInternal(rt)
	tooSmall := command
	tooSmall.Terminal.Records = 1
	_, err = internal.PrepareV4MigrationTarget(ctx, tooSmall, node.domain.OperationAdmission)
	require.ErrorIs(t, err, store.ErrInvalidExportBudget)
	result, err := internal.PrepareV4MigrationTarget(ctx, command, node.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, source.CutEntry, result.SourceCut)
	require.Equal(t, prepared.PrepareEntry, result.SourcePrepared)
	require.Equal(t, hold, result.Hold)
	require.Greater(t, result.Applied.Index, hold.PrepareIndex)
	require.NotZero(t, result.CapacityPlan)
	retry, err := internal.PrepareV4MigrationTarget(ctx, command, node.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, result, retry)

	meta, ok := rt.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	raw, err := store.ReadV4TargetPreparation(ctx, meta, cut.JobID)
	require.NoError(t, err)
	var durable kv.V4TargetPreparation
	require.NoError(t, json.Unmarshal(raw, &durable))
	require.Equal(t, result, durable)
}

func testV4SourceRejectsUnservableDescriptor(t *testing.T, ctx context.Context, producer *adapter.Internal,
	admission kv.OperationAdmission, cut distribution.MigrationCut, source kv.V4SourcePreparation, invalid kv.V4SourceExportPlan,
) {
	t.Helper()
	invalid.TargetBrackets = slices.Clone(invalid.TargetBrackets)
	var opening pb.MigrationV4AuthenticatedHeader
	require.NoError(t, pb.UnmarshalMigrationV4(invalid.TargetBrackets[0].Header, &opening))
	opening.Header.DescriptorDigest = source.Reservation[:]
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&opening)
	require.NoError(t, err)
	invalid.TargetBrackets[0].Header = raw
	_, err = producer.PrepareV4MigrationSource(ctx, cut, source.TargetWatermark, invalid, admission)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
}

func nativeTestSourcePlan(t *testing.T, brackets []kv.V4TargetBracket, terminal store.V4ControlCapacity) kv.V4SourceExportPlan {
	t.Helper()
	plan := kv.V4SourceExportPlan{TargetBrackets: brackets, Terminal: terminal}
	for _, bracket := range brackets {
		var opening pb.MigrationV4AuthenticatedHeader
		require.NoError(t, pb.UnmarshalMigrationV4(bracket.Header, &opening))
		plan.SourceCredits = append(plan.SourceCredits, store.V4BracketCapacity{
			Bracket: opening.GetHeader().GetBracketId(), MaxPages: bracket.MaxPages,
			Control: store.V4ControlCapacity{Records: 16, Bytes: 64 << 10},
		})
	}
	slices.SortFunc(plan.SourceCredits, func(a, b store.V4BracketCapacity) int { return cmp.Compare(a.Bracket, b.Bracket) })
	return plan
}

func v4NativeTargetBrackets(t *testing.T, cluster raftbootstrap.UUID, cut distribution.MigrationCut,
	source kv.V4SourcePreparation, target store.MVCCHistoryHold,
) []kv.V4TargetBracket {
	t.Helper()
	sourceHold, err := kv.V4HistoryHoldDigest(source.Hold)
	require.NoError(t, err)
	targetHold, err := kv.V4HistoryHoldDigest(target)
	require.NoError(t, err)
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	require.NoError(t, err)
	cut.FenceTS, cut.TargetWatermark = source.FenceTS, source.TargetWatermark
	descriptor, err := distribution.OwnershipPartitionDescriptorHash((distribution.MigrationDecision{Cut: cut}).Target())
	require.NoError(t, err)
	require.NotEqual(t, source.Reservation[:], descriptor)
	var brackets []kv.V4TargetBracket
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		header := &pb.MigrationV4JobHeader{
			JobId: cut.JobID, SourceGroupId: cut.Source.GroupID, TargetGroupId: cut.TargetGroup, BracketId: entry.BracketID,
			SourceLineage: cluster[:], TargetLineage: cluster[:], OwnershipGeneration: kv.V4OwnershipGeneration(source.Reservation),
			SourceConfigurationIndex: source.Hold.ConfigurationIndex, TargetConfigurationIndex: target.ConfigurationIndex,
			DescriptorDigest: descriptor, SourceHoldId: sourceHold[:], TargetHoldId: targetHold[:],
			HistoryFloor: source.Hold.Floor, FencedCut: source.FenceTS, RouteStart: cut.Source.Start, RouteEnd: cut.Source.End,
			PhysicalStart: entry.Start, PhysicalEnd: entry.End,
		}
		opening := &pb.MigrationV4AuthenticatedHeader{Header: header, AuthorityProof: source.CutEntry.Digest[:]}
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(opening)
		require.NoError(t, err)
		brackets = append(brackets, kv.V4TargetBracket{
			Header: raw, Profile: store.MigrationV4PageLimits{ScanRows: 64, Rows: 16, KeyBytes: 4096, Bytes: 4096},
			Generation: store.GenerationCapacity{Rows: 32, Bytes: 4096}, MaxPages: 2,
		})
	}
	return brackets
}

func testV4TargetWatermark(t *testing.T, target *enablementProtectedNode) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	rt := target.runtime
	admitted, finish, err := target.domain.OperationAdmission(ctx, rt.Spec.ID, kv.AdmissionMaintenance)
	require.NoError(t, err)
	_, err = rt.Engine.LinearizableRead(admitted)
	err = finish(err)
	require.NoError(t, err)
	return rt.Store.LastCommitTS()
}

func testReserveV4NativeCatalog(t *testing.T, source *enablementProtectedNode, targetGroup uint64) distribution.MigrationCut {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	rt := source.runtime
	source.domain.ConfigureProtectedMigrationCatalog(rt.Spec.ID)
	catalog := distribution.NewCatalogStore(rt.Store)
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, snapshot.Routes, 1)
	parent := snapshot.Routes[0]
	digest, err := distribution.OwnershipPartitionDescriptorHash(parent)
	require.NoError(t, err)
	engine, ok := rt.Engine.(raftengine.TermFencedProposer)
	require.True(t, ok)
	intent := kv.MigrationV4CatalogCommand{ExpectedVersion: snapshot.Version, CatalogRouteID: parent.RouteID,
		CommitTS: snapshot.ReadTS + 1, ParentRouteID: parent.RouteID, ParentDigest: [32]byte(digest),
		TargetGroupID: targetGroup, SplitKey: []byte("m")}
	operation := raftbootstrap.OperationID{1}
	cut, err := proposeV4CatalogReservation(ctx, rt, engine, intent, operation, 1)
	require.NoError(t, err)
	recovered, err := proposeV4CatalogReservation(ctx, rt, engine, intent, operation, 1)
	require.NoError(t, err)
	require.Equal(t, cut, recovered)
	return cut
}

func stageTestV4HistoryParticipant(t *testing.T, artifacts string, groupID uint64) func() *enablementProtectedNode {
	t.Helper()
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	identities := multiEnablementIdentities(t, base)
	source := identities[0]
	source.raw.Members = slices.Clone(source.raw.Members)
	for index := range source.raw.Members {
		source.raw.Members[index].Groups = []uint64{groupID}
	}
	group := noderuntime.GroupSpec{ID: groupID, Address: source.address}
	source.dir = enablementLegacyCut(t, base, group, func(st store.MVCCStore) {
		// Provision the allocator before the signed baseline. The protected
		// reservation, holds, fence and cut then use native Raft proposals.
		require.NoError(t, st.PutAt(t.Context(), distribution.CatalogNextSplitJobIDKey(),
			distribution.EncodeCatalogNextSplitJobID(1), st.LastCommitTS()+1, 0))
	})
	configPath := filepath.Join(source.configDir, fmt.Sprintf("group-%d.json", groupID))
	writeMVCCActivationTestJSON(t, source.configDir, filepath.Base(configPath), source.raw)
	cfg, err := clusterbootstrap.LoadBootstrapPeerConfig(configPath)
	require.NoError(t, err)
	source.config = cfg
	manifest := enablementSignedBaseline(t, source.dir, cfg, group)
	signer := *cfg
	signer.Provisions = cfg.Provisions[:1]
	baseline := enablementMigrateAndCertify(t, source.dir, &signer, manifest)
	source.raw.ActivationFile = filepath.Join(source.configDir, "activation.bin")
	require.NoError(t, os.WriteFile(source.raw.ActivationFile, baseline, 0o600))
	writeMVCCActivationTestJSON(t, source.configDir, filepath.Base(configPath), source.raw)
	enablementStartProtected(t, base, source.configDir, group).close()
	trust := installLearnerTestTrust(t, artifacts, source, identities[1], manifest)
	return func() *enablementProtectedNode {
		node := enablementStartProtected(t, base, source.configDir, group)
		publishLearnerTestMVCCActivation(t, node, &trust, artifacts)
		enableScopedActivationTestFences(t, node)
		publishTestV4HistoryActivation(t, node, trust)
		return node
	}
}

func publishTestV4HistoryActivation(t *testing.T, node *enablementProtectedNode, trust mvccActivationTrust) {
	t.Helper()
	rt := node.runtime
	st, ok := rt.Store.(scopedMigrationActivationStore)
	require.True(t, ok)
	reader, ok := rt.Engine.(scopedMigrationNativeConfiguration)
	require.True(t, ok)
	key, ok := rt.BootstrapPeerConfig.ServerTLS.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	require.True(t, ok)
	member := rt.BootstrapPeerConfig.Local.Member
	var attempt kv.MigrationDrainPublication
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		_, err := store.ReadRouteActivationRecord(ctx, st)
		if err == nil {
			return
		}
		require.ErrorIs(collect, err, store.ErrKeyNotFound)
		conf, _, ready := reader.NativeConfigurationSnapshot()
		require.True(collect, ready)
		cut, err := scopedMigrationProposalCut(st, rt.Engine)
		require.NoError(collect, err)
		if attempt.Inventory.Index == 0 || (cut != attempt.Inventory.Index && cut != attempt.Inventory.Index-1) {
			attempt = signedScopedActivationTestArtifact(t, ctx, st, conf, trust, key, member, cut+1)
		}
		require.NoError(collect, proposeScopedMigrationActivation(ctx, rt, rt.Engine, st, rt.Engine, &trust, attempt))
	}, enablementE2EWait, 50*time.Millisecond)
	require.Eventually(t, rt.PublicReady, enablementE2EWait, 20*time.Millisecond)
}

func enableScopedActivationTestFences(t *testing.T, node *enablementProtectedNode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	owned, op, err := node.domain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	engine := node.runtime.Engine
	result, err := engine.Propose(owned, kv.EncodeCommitTSFenceActivation())
	require.NoError(t, err)
	require.Nil(t, result.Response)
	status := engine.Status()
	proof := raftengine.VersionCASProof{Term: status.Term, ConfigurationIndex: status.ConfigurationIndex}
	result, err = engine.Propose(raftengine.WithVersionCASProof(owned, proof), kv.EncodeMigrationVersionIdentityActivation())
	require.NoError(t, err)
	require.Nil(t, result.Response)
	require.NoError(t, clusterbootstrap.FinishBootstrapIngress(op, nil))
}

func testCommitScopedDrainActivation(t *testing.T, node *enablementProtectedNode, trust mvccActivationTrust, artifacts string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	rt := node.runtime
	st, ok := rt.Store.(scopedMigrationActivationStore)
	require.True(t, ok)
	confReader, ok := rt.Engine.(scopedMigrationNativeConfiguration)
	require.True(t, ok)
	configuration, _, ready := confReader.NativeConfigurationSnapshot()
	require.True(t, ready)
	key, ok := rt.BootstrapPeerConfig.ServerTLS.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	require.True(t, ok)
	member := rt.BootstrapPeerConfig.Local.Member
	applied, err := scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	stale := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied)
	frame, err := kv.MarshalMigrationDrainPublication(stale)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	_, err = st.ReadMigrationDrainInventory(ctx)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	applied, err = scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	published := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied+1)
	frame, err = kv.MarshalMigrationDrainPublication(published)
	require.NoError(t, err)
	require.NoError(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame))
	_, err = node.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: []byte("after-drain"), Value: []byte("intervening-write")},
	}})
	require.NoError(t, err)
	frame, err = kv.MarshalRouteScopedMigrationActivation(published.Activation)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	_, err = store.ReadRouteActivationRecord(ctx, st)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	applied, err = scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	testRejectRegressingMigrationDrain(t, ctx, rt, st, configuration, trust, key, member, applied+1)
	applied, err = scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	replacement := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied+1)
	frame, err = kv.MarshalMigrationDrainPublication(replacement)
	require.NoError(t, err)
	require.NoError(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame))
	frame, err = kv.MarshalRouteScopedMigrationActivation(published.Activation)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	applied, err = scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	p := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied+1)
	writeMVCCActivationTestJSON(t, artifacts, fmt.Sprintf("group-%d.route-request.json", trust.Group), p)
	require.NoError(t, watchScopedMigrationActivation(ctx, rt, rt.Engine, artifacts))
	record, err := store.ReadRouteActivationRecord(ctx, st)
	require.NoError(t, err)
	require.Equal(t, p.Activation.Attempt, record.Attempt)
	require.Equal(t, p.Inventory.Index+1, record.Entry.Index)
	require.Eventually(t, rt.PublicReady, enablementE2EWait, 20*time.Millisecond)
	frame, err = kv.MarshalRouteScopedMigrationActivation(published.Activation)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	unchanged, err := store.ReadRouteActivationRecord(ctx, st)
	require.NoError(t, err)
	require.Equal(t, record, unchanged)
	applied, err = scopedMigrationProposalCut(st, rt.Engine)
	require.NoError(t, err)
	policy, err := kv.LoadAppliedBootstrapPolicy(ctx, st, raftbootstrap.Identity{Cluster: p.Inventory.Lineage, Group: p.Inventory.Group}, applied)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRouteVersion, policy.Version)
}

func testRejectRegressingMigrationDrain(t *testing.T, ctx context.Context, rt *clusterbootstrap.GroupRuntime, st scopedMigrationActivationStore,
	configuration raftengine.NativeConfiguration, trust mvccActivationTrust, key ed25519.PrivateKey, member, index uint64,
) {
	t.Helper()
	p := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, index)
	p.Inventory.CatalogIndex = 1
	attempt, err := p.Inventory.ActivationAttempt()
	require.NoError(t, err)
	p.Activation.Attempt, p.Activation.Authorization = attempt, nil
	require.NoError(t, trust.addScopedMigrationApproval(&p, member, key))
	require.ErrorIs(t, checkMigrationDrainReplacement(ctx, st, p.Inventory.CatalogIndex), kv.ErrMigrationActivationCutChanged)
	frame, err := kv.MarshalMigrationDrainPublication(p)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
}

func signedScopedActivationTestArtifact(t *testing.T, ctx context.Context, st scopedMigrationActivationStore, configuration raftengine.NativeConfiguration,
	trust mvccActivationTrust, key ed25519.PrivateKey, member, index uint64,
) kv.MigrationDrainPublication {
	t.Helper()
	logical, found, err := st.ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, found)
	catalog, err := distribution.NewCatalogStore(st).Snapshot(ctx)
	require.NoError(t, err)
	digest, err := json.Marshal(catalog)
	require.NoError(t, err)
	catalogIndex, known, err := st.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	drain := store.MigrationDrainInventory{
		Group: logical.Group, Lineage: logical.Lineage, Index: index, CatalogIndex: catalogIndex,
		FenceDigest: sha256.Sum256(digest), Jobs: []store.MigrationDrainJob{},
	}
	attempt, err := drain.ActivationAttempt()
	require.NoError(t, err)
	p := kv.MigrationDrainPublication{Inventory: drain, Activation: kv.RouteScopedMigrationActivation{
		Group: trust.Group, Lineage: trust.Lineage, Configuration: configuration,
		LogicalActivation: logical, Attempt: attempt, DrainFence: drain.FenceDigest, Manifest: kv.RouteScopedMigrationManifest(),
	}}
	require.NoError(t, trust.addScopedMigrationApproval(&p, member, key))
	return p
}
