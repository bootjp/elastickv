package server

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmin"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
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
	pb.RegisterRaftAdminServer(process.server, raftadmin.NewServer(runtime.Engine, raftadmin.ServerOptions{}))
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
	provision := t.TempDir()
	verifyProtectedMVCCProvisionRetry(t, source, provision)
	t.Setenv(mvccRecoveryProvisionDirEnv, provision)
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

func verifyProtectedMVCCProvisionRetry(t *testing.T, peer *multiEnablementIdentity, provision string) {
	t.Helper()
	fsmDir := filepath.Join(peer.dir, "fsm.db")
	formatPath := filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT")
	proofPath := filepath.Join(fsmDir, "ELASTICKV-MVCC-PROTECTED-MIGRATION")
	initialFormat, err := os.ReadFile(formatPath)
	require.NoError(t, err)
	provisionOnce := func() {
		t.Helper()
		handled, err := DispatchMVCCMigration([]string{"provision-mvcc-recovery", "--raft-data-dir", peer.dir,
			"--provision-dir", provision, "--raft-id", peer.id, "--protected-peer-config-dir", peer.configDir}, io.Discard, io.Discard)
		require.True(t, handled)
		require.NoError(t, err)
	}
	provisionOnce()
	receiptPath := filepath.Join(provision, "group-1.json")
	receipt, err := os.ReadFile(receiptPath)
	require.NoError(t, err)

	// Recreate the durable state after the receipt, before the proof.
	require.NoError(t, os.WriteFile(formatPath, initialFormat, 0o600))
	require.NoError(t, os.Remove(proofPath))
	provisionOnce()
	proof, err := os.ReadFile(proofPath)
	require.NoError(t, err)

	// Recreate an interruption after the proof, before the format exchange.
	require.NoError(t, os.WriteFile(formatPath, initialFormat, 0o600))
	require.NoError(t, os.WriteFile(formatPath+".tmp", []byte("interrupted publication"), 0o600))
	provisionOnce()
	provisionOnce()
	retainedReceipt, err := os.ReadFile(receiptPath)
	require.NoError(t, err)
	require.True(t, sha256.Sum256(receipt) == sha256.Sum256(retainedReceipt), "the original receipt must be reused")
	retainedProof, err := os.ReadFile(proofPath)
	require.NoError(t, err)
	require.Equal(t, proof, retainedProof)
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
	testProtectedV4Participants(t, false)
}

func TestProtectedV4ParticipantAbortReleasesReservationsThroughNativeRaft(t *testing.T) {
	testProtectedV4Participants(t, true)
}

func testProtectedV4Participants(t *testing.T, abort bool) {
	t.Helper()
	artifacts := t.TempDir()
	first, reopenSource := stageTestV4HistoryParticipant(t, artifacts, 1, 2)
	second, reopenTarget := stageTestV4HistoryParticipant(t, artifacts, 2, 1)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	source := first()
	target := second()
	writeV4SourceHistory(t, source)
	cut := testReserveV4NativeCatalog(t, source, target.runtime.Spec.ID)
	testV4RejectsPromotedSource(t, source, target, cut)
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
	testV4TargetPreparation(t, source, target, cut, prepared, targetHold, reopenSource, reopenTarget, abort)
}

func testV4RejectsPromotedSource(t *testing.T, source, target *enablementProtectedNode, cut distribution.MigrationCut) {
	t.Helper()
	cut.Source.MinWriteTSExclusive = 1
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	for _, node := range []*enablementProtectedNode{source, target} {
		participant := nativeV4HistoryTestInternal(node.runtime)
		_, err := participant.PrepareV4MigrationHistory(ctx, cut, max(1, node.runtime.Store.LastCommitTS()), node.domain.OperationAdmission)
		require.ErrorIs(t, err, distribution.ErrMigrationPromotedSource)
		retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, node.runtime.Store)
		_, _, held, err := retainer.ReadMVCCHistoryHold(ctx)
		require.NoError(t, err)
		require.False(t, held)
	}
}

func TestProtectedV4CatalogAbortRecoversThroughNativeRaft(t *testing.T) {
	artifacts := t.TempDir()
	start, reopen := stageTestV4HistoryParticipant(t, artifacts, 1, 2)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	source := start()
	cut := testReserveV4NativeCatalog(t, source, 2)
	testConfirmProtectedHistory(t, source, cut)
	producer := nativeV4HistoryTestInternal(source.runtime)
	frozen, err := producer.AdvanceV4SourcePreparation(t.Context(), cut, source.runtime.Store.LastCommitTS(), source.domain.OperationAdmission)
	require.NoError(t, err)
	require.Positive(t, frozen.Frozen.Index)
	require.Zero(t, frozen.PrepareEntry.Index)
	catalog := distribution.NewCatalogStore(source.runtime.Store)
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	root := before.Routes[0]
	intent := kv.MigrationV4CatalogCommand{
		ExpectedVersion: before.Version, CatalogRouteID: root.RouteID, CommitTS: before.ReadTS + 1, AbortJobID: cut.JobID,
	}
	operation := raftbootstrap.OperationID{2}
	abort, err := proposeV4CatalogAbort(ctx, source.runtime, intent, operation)
	require.NoError(t, err)
	require.Equal(t, cut, abort.Cut)
	require.Equal(t, cut.Version+1, abort.Version)

	source.close()
	source = reopen()
	recovered, err := proposeV4CatalogAbort(ctx, source.runtime, intent, operation)
	require.NoError(t, err)
	require.Equal(t, abort, recovered)
	producer = nativeV4HistoryTestInternal(source.runtime)
	require.NoError(t, producer.PublishV4Abort(ctx, cut.JobID, protectedV4AbortResolver(source.runtime), source.domain.OperationAdmission))
	assertV4ParticipantAborted(t, ctx, source, recovered)
	source.close()
	source = reopen()
	meta := testutil.RequireType[store.RaftControlMetadataStore](t, source.runtime.Store)
	_, err = kv.ReadV4SourcePreparation(ctx, meta, cut.JobID)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	catalog = distribution.NewCatalogStore(source.runtime.Store)
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, after.Routes, 2)
	require.Equal(t, abort.Version, after.Version)
	require.Equal(t, distribution.RouteStateActive, after.Routes[1].State)
	require.Equal(t, cut.Source.GroupID, after.Routes[1].GroupID)
}

func writeV4SourceHistory(t *testing.T, source *enablementProtectedNode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	key, value := []byte("v4-moved"), []byte("held history")
	_, err := source.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: key, Value: value},
	}})
	require.NoError(t, err)
	actual, err := source.runtime.Store.GetAt(ctx, key, source.runtime.Store.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, value, actual)
}

func testV4TargetPreparation(t *testing.T, sourceNode, node *enablementProtectedNode, cut distribution.MigrationCut,
	source kv.V4SourcePreparation, hold store.MVCCHistoryHold, reopenSource, reopenTarget func() *enablementProtectedNode, abort bool,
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
	testV4SourceRejectsInsufficientExportCapacity(t, ctx, producer, sourceNode.domain.OperationAdmission, cut, source, sourcePlan)
	ceiling := command.Brackets[0]
	ceiling.Header = nil
	insufficient := ceiling
	insufficient.Generation.Bytes = 0
	_, _, err := producer.PrepareV4MigrationSourceWithCapacity(ctx, cut, source.TargetWatermark,
		hold, insufficient, sourceNode.domain.OperationAdmission)
	require.ErrorIs(t, err, store.ErrInvalidExportBudget)
	checkV4SourceRejectsTargetHolds(t, ctx, producer, sourceNode.domain.OperationAdmission, cut, source, hold, ceiling)
	prepared, plan, err := producer.PrepareV4MigrationSourceWithCapacity(ctx, cut, source.TargetWatermark,
		hold, ceiling, sourceNode.domain.OperationAdmission)
	require.NoError(t, err)
	require.Greater(t, prepared.PrepareEntry.Index, source.CutEntry.Index)
	require.Len(t, plan.TargetBrackets, len(command.Brackets))
	require.Len(t, plan.SourceCredits, len(command.Brackets))
	sourceNode.close()
	sourceNode = reopenSource()
	sourceNode.domain.ConfigureProtectedMigrationCatalog(sourceNode.runtime.Spec.ID)
	producer = nativeV4HistoryTestInternal(sourceNode.runtime)
	sourceRetry, planRetry, err := producer.PrepareV4MigrationSourceWithCapacity(ctx, cut, source.TargetWatermark,
		hold, kv.V4TargetBracket{}, sourceNode.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, prepared, sourceRetry)
	require.Equal(t, plan, planRetry)
	command.Source, command.Brackets, command.Terminal = prepared, plan.TargetBrackets, plan.Terminal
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
	if abort {
		staged := testV4TransferRPC(t, sourceNode, node, cut, prepared, command.Brackets, 0)
		testV4ParticipantAbort(t, sourceNode, node, cut, staged, reopenTarget)
		return
	}
	checkpoint := testV4SourceCheckpoint(t, ctx, producer, sourceNode.domain.OperationAdmission, cut, prepared, command.Brackets[0])
	testV4TargetCheckpoint(t, ctx, internal, node.domain.OperationAdmission, cut, checkpoint)
	brackets := testV4TransferRPC(t, sourceNode, node, cut, prepared, command.Brackets, checkpoint.Bracket)

	meta, ok := rt.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	raw, err := store.ReadV4TargetPreparation(t.Context(), meta, cut.JobID)
	require.NoError(t, err)
	var durable kv.V4TargetPreparation
	require.NoError(t, json.Unmarshal(raw, &durable))
	require.Equal(t, result, durable)
	decision := testV4CatalogCommit(t, sourceNode, node, cut, prepared, durable, brackets)
	node.close()
	recovered := reopenTarget()
	read := recoverNativeV4Decision(t, sourceNode, cut.JobID)
	require.Equal(t, decision, read)
	testV4OwnershipPublication(t, sourceNode, recovered, read)
}

func testV4ParticipantAbort(t *testing.T, source, target *enablementProtectedNode, cut distribution.MigrationCut,
	staged map[[32]byte]nativeV4TransferBracket, reopenTarget func() *enablementProtectedNode,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	catalog := distribution.NewCatalogStore(source.runtime.Store)
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(before))
	runner := adapter.NewDistributionServer(routes, catalog,
		adapter.WithDistributionCoordinator(source.coordinate),
		adapter.WithFixedCatalogStore(source.runtime.Store),
		adapter.WithProtectedSplitRecovery(
			newProtectedV4Recovery(source.runtime, catalog, []*clusterbootstrap.GroupRuntime{source.runtime, target.runtime}),
			newProtectedV4Abandon(source.runtime, catalog, routes, source.coordinate),
		),
	)
	for _, env := range []string{adapter.MigrationImportOpcodeEnv, adapter.MigrationPromoteOpcodeEnv, adapter.MigrationCleanupOpcodeEnv} {
		t.Setenv(env, "false")
	}
	auth := nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}
	require.ErrorContains(t, auth.SplitMigrationLocalReadinessGate(ctx), adapter.MigrationImportOpcodeEnv)
	client, token := nativeV4AbandonClient(t, ctx, source.runtime, runner, auth.SplitMigrationLocalReadinessGate)
	request := &pb.AbandonSplitJobRequest{JobId: cut.JobID}
	_, err = client.AbandonSplitJob(ctx, request)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	operator := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	abandon := func() error {
		_, err := client.AbandonSplitJob(operator, request)
		return err
	}
	concurrent := new(errgroup.Group)
	concurrent.Go(abandon)
	concurrent.Go(abandon)
	require.NoError(t, concurrent.Wait())
	decision, err := protectedV4AbortResolver(source.runtime)(ctx, cut.JobID)
	require.NoError(t, err)
	_, err = client.AbandonSplitJob(operator, request)
	require.NoError(t, err)
	runCtx, stopRunner := context.WithCancel(ctx)
	defer stopRunner()
	group := new(errgroup.Group)
	startDistributionSplitJobRunner(runCtx, group, runner, auth.SplitMigrationLocalReadinessGate)
	sourceMeta := testutil.RequireType[store.RaftControlMetadataStore](t, source.runtime.Store)
	targetMeta := testutil.RequireType[store.RaftControlMetadataStore](t, target.runtime.Store)
	require.Eventually(t, func() bool {
		_, sourceErr := store.ReadV4ParticipantAbort(ctx, sourceMeta, cut.JobID)
		_, targetErr := store.ReadV4ParticipantAbort(ctx, targetMeta, cut.JobID)
		return sourceErr == nil && targetErr == nil
	}, enablementE2EWait, 25*time.Millisecond)
	stopRunner()
	require.NoError(t, group.Wait())
	for _, node := range []*enablementProtectedNode{source, target} {
		participant := nativeV4HistoryTestInternal(node.runtime)
		assertV4ParticipantAborted(t, ctx, node, decision)
		require.NoError(t, participant.PublishV4Abort(ctx, decision.Cut.JobID, protectedV4AbortResolver(source.runtime), node.domain.OperationAdmission))
	}
	target.close()
	target = reopenTarget()
	assertV4ParticipantAborted(t, ctx, target, decision)
	meta, ok := target.runtime.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	for digest, bracket := range staged {
		_, _, err := store.StoredGeneration(ctx, meta, cut.JobID, bracket.id, digest)
		require.Error(t, err, "ABORT released bracket %d", bracket.id)
	}
	reopened := nativeV4HistoryTestInternal(target.runtime)
	require.NoError(t, reopened.PublishV4Abort(ctx, decision.Cut.JobID, protectedV4AbortResolver(source.runtime), target.domain.OperationAdmission))
}

func nativeV4AbandonClient(t *testing.T, ctx context.Context, runtime *clusterbootstrap.GroupRuntime, dist *adapter.DistributionServer,
	ready adapter.MigrationReadinessGate,
) (pb.DistributionClient, string) {
	t.Helper()
	const token = "test-v4-operator-token"
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	unary, stream := adapter.SplitMigrationTokenAuth(token, false, true)
	transport := runtime.TransportServerOptions
	require.NotEmpty(t, transport)
	gate := &clusterbootstrap.StartupPublicKVGate{Domain: runtime.BootstrapDomain, BlockRuntime: func() bool { return !runtime.PublicReady() }}
	gate.MarkReady()
	options := raftRuntimeServerOptions(transport, nodeauth.AdminGRPCInterceptors{
		Unary:          []grpc.UnaryServerInterceptor{unary, gate.UnaryInterceptor},
		Stream:         []grpc.StreamServerInterceptor{stream, gate.StreamInterceptor},
		MigrationReady: ready, MigrationToken: token,
	})
	server := grpc.NewServer(options...)
	pb.RegisterDistributionServer(server, dist)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	clientTLS := runtime.BootstrapPeerConfig.ClientTLS.Clone()
	clientTLS.VerifyConnection = nativeV4TransferPin(runtime.BootstrapPeerConfig.Local.Key)
	client, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return pb.NewDistributionClient(client), token
}

func assertV4ParticipantAborted(t *testing.T, ctx context.Context, node *enablementProtectedNode, decision distribution.MigrationAbort) {
	t.Helper()
	meta, ok := node.runtime.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	expected, err := decision.MarshalBinary()
	require.NoError(t, err)
	receipt, err := store.ReadV4ParticipantAbort(ctx, meta, decision.Cut.JobID)
	require.NoError(t, err)
	require.Equal(t, expected, receipt)
	retainer, ok := node.runtime.Store.(store.MVCCHistoryRetainer)
	require.True(t, ok)
	_, _, present, err := retainer.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, present)
	reader, ok := node.runtime.Store.(store.MigrationTargetReadinessReader)
	require.True(t, ok)
	states, err := reader.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	for _, state := range states {
		if state.JobID == decision.Cut.JobID {
			require.False(t, state.Armed)
		}
	}
}

func testV4SourceCheckpoint(t *testing.T, ctx context.Context, producer *adapter.Internal,
	admission kv.OperationAdmission, cut distribution.MigrationCut, source kv.V4SourcePreparation, bracket kv.V4TargetBracket,
) kv.V4SourceExportCheckpoint {
	t.Helper()
	var opening pb.MigrationV4AuthenticatedHeader
	require.NoError(t, pb.UnmarshalMigrationV4(bracket.Header, &opening))
	id := opening.GetHeader().GetBracketId()
	first, err := producer.CommitV4SourceExportCheckpoint(ctx, cut, source.TargetWatermark, id, 1, admission)
	require.NoError(t, err)
	retry, err := producer.CommitV4SourceExportCheckpoint(ctx, cut, source.TargetWatermark, id, 1, admission)
	require.NoError(t, err)
	require.Equal(t, first, retry)
	require.Greater(t, first.Applied.Index, source.PrepareEntry.Index)
	var page pb.MigrationV4Page
	require.NoError(t, pb.UnmarshalMigrationV4(first.Canonical, &page))
	require.True(t, page.GetTerminal())
	var seal pb.MigrationV4Seal
	require.NoError(t, pb.UnmarshalMigrationV4(first.Seal, &seal))
	require.EqualValues(t, 1, seal.GetEventCount())
	require.Equal(t, page.GetHeaderDigest(), seal.GetHeaderDigest())
	require.Len(t, page.GetOrderedEvents().GetEvents(), 1)
	require.Equal(t, []byte("v4-moved"), page.GetOrderedEvents().GetEvents()[0].GetRawKey())
	require.Equal(t, []byte("held history"), page.GetOrderedEvents().GetEvents()[0].GetPayload())
	return first
}

func testV4TargetCheckpoint(t *testing.T, ctx context.Context, target *adapter.Internal,
	admission kv.OperationAdmission, cut distribution.MigrationCut, checkpoint kv.V4SourceExportCheckpoint,
) {
	t.Helper()
	_, err := target.ApplyV4TargetCheckpoint(ctx, cut, checkpoint, true, admission)
	require.ErrorIs(t, err, store.ErrMigrationOwnership, "seal cannot precede the terminal page")
}

type nativeV4TransferBracket struct {
	id, terminal uint64
	opening      []byte
	seal         []byte
}

func commitNativeV4TransferBrackets(t *testing.T, ctx context.Context, source *enablementProtectedNode, actor *adapter.Internal,
	cut distribution.MigrationCut, prepared kv.V4SourcePreparation, openings []kv.V4TargetBracket,
) map[[32]byte]nativeV4TransferBracket {
	t.Helper()
	byDigest := make(map[[32]byte]nativeV4TransferBracket, len(openings))
	for _, opening := range openings {
		var header pb.MigrationV4AuthenticatedHeader
		require.NoError(t, pb.UnmarshalMigrationV4(opening.Header, &header))
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(header.Header)
		require.NoError(t, err)
		id := header.GetHeader().GetBracketId()
		digest := sha256.Sum256(raw)
		var terminal kv.V4SourceExportCheckpoint
		for sequence := uint64(1); sequence <= opening.MaxPages; sequence++ {
			terminal, err = actor.CommitV4SourceExportCheckpoint(ctx, cut, prepared.TargetWatermark, id, sequence, source.domain.OperationAdmission)
			require.NoError(t, err)
			if len(terminal.Seal) != 0 {
				break
			}
		}
		require.NotEmpty(t, terminal.Seal, "source bracket %d must reach a sealed terminal page", id)
		byDigest[digest] = nativeV4TransferBracket{id: id, terminal: terminal.Sequence, opening: opening.Header, seal: terminal.Seal}
	}
	return byDigest
}

func testV4TransferRPC(t *testing.T, source, target *enablementProtectedNode, cut distribution.MigrationCut,
	prepared kv.V4SourcePreparation, openings []kv.V4TargetBracket, retryBracket uint64,
) map[[32]byte]nativeV4TransferBracket {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	sourceInternal := nativeV4HistoryTestInternal(source.runtime)
	brackets := commitNativeV4TransferBrackets(t, ctx, source, sourceInternal, cut, prepared, openings)
	resolve := func(ctx context.Context, want [32]byte, seq uint64) (distribution.MigrationCut, []byte, kv.V4SourceExportCheckpoint, error) {
		bracket, found := brackets[want]
		if !found || seq == 0 || seq > bracket.terminal {
			return distribution.MigrationCut{}, nil, kv.V4SourceExportCheckpoint{}, store.ErrMigrationOwnership
		}
		checkpoint, err := sourceInternal.CommitV4SourceExportCheckpoint(ctx, cut, prepared.TargetWatermark,
			bracket.id, seq, source.domain.OperationAdmission)
		return cut, bracket.opening, checkpoint, err
	}
	targetInternal := nativeV4HistoryTestInternal(target.runtime)
	client := nativeV4TransferClient(t, ctx, source.runtime.BootstrapPeerConfig, target.runtime.BootstrapPeerConfig,
		adapter.NewMigrationV4Receiver(targetInternal, target.domain.OperationAdmission, resolve))
	for _, bracket := range brackets {
		transferNativeV4Bracket(t, ctx, source, sourceInternal, client, cut, prepared, bracket)
		if bracket.id == retryBracket {
			transferNativeV4Bracket(t, ctx, source, sourceInternal, client, cut, prepared, bracket)
		}
	}
	return brackets
}

func transferNativeV4Bracket(t *testing.T, ctx context.Context, source *enablementProtectedNode, actor *adapter.Internal,
	client pb.MigrationV4Client, cut distribution.MigrationCut, prepared kv.V4SourcePreparation, bracket nativeV4TransferBracket,
) {
	t.Helper()
	ack, err := actor.TransferV4SourceBracket(ctx, client, cut, prepared.TargetWatermark,
		bracket.id, bracket.terminal, source.domain.OperationAdmission)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(bracket.seal), ack)
}

func nativeV4TransferClient(t *testing.T, ctx context.Context, source, target *clusterbootstrap.BootstrapPeerConfig,
	receiver pb.MigrationV4Server,
) pb.MigrationV4Client {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NotEqual(t, source.Local.Key, target.Local.Key)
	serverTLS := target.ServerTLS.Clone()
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	serverTLS.ClientCAs = source.ClientTLS.RootCAs
	serverTLS.VerifyConnection = nativeV4TransferPin(source.Local.Key)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)), adapter.MigrationV4CodecOption(false))
	t.Cleanup(server.Stop)
	pb.RegisterMigrationV4Server(server, receiver)
	go func() { _ = server.Serve(listener) }()
	clientTLS := source.ClientTLS.Clone()
	clientTLS.RootCAs = target.ClientTLS.RootCAs
	clientTLS.VerifyConnection = nativeV4TransferPin(target.Local.Key)
	client, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return pb.NewMigrationV4Client(client)
}

func nativeV4TransferPin(want [32]byte) func(tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 ||
			sha256.Sum256(state.PeerCertificates[0].RawSubjectPublicKeyInfo) != want {
			return status.Error(codes.Unauthenticated, "unexpected V4 transfer peer")
		}
		return nil
	}
}

func testV4CatalogCommit(t *testing.T, source, target *enablementProtectedNode, cut distribution.MigrationCut,
	sourcePrepare kv.V4SourcePreparation, targetPrepare kv.V4TargetPreparation, brackets map[[32]byte]nativeV4TransferBracket,
) distribution.MigrationDecision {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	sourceRaw, err := json.Marshal(sourcePrepare)
	require.NoError(t, err)
	targetRaw, err := json.Marshal(targetPrepare)
	require.NoError(t, err)
	cut.SourcePrepare, cut.TargetPrepare = sha256.Sum256(sourceRaw), sha256.Sum256(targetRaw)
	cut.FenceTS, cut.TargetWatermark = sourcePrepare.FenceTS, targetPrepare.Watermark
	pair := nativeV4CatalogCommitPair(t, ctx, target, cut, sourcePrepare.Manifest, brackets)
	rt := source.runtime
	snapshot, err := distribution.NewCatalogStore(rt.Store).Snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, snapshot.Routes, 2)
	intent := kv.MigrationV4CatalogCommand{ExpectedVersion: snapshot.Version, CatalogRouteID: snapshot.Routes[0].RouteID,
		CommitTS: max(snapshot.ReadTS, cut.FenceTS) + 1, Commit: &pair}
	operation := raftbootstrap.OperationID{2}
	decision, err := proposeV4CatalogCommit(ctx, rt, intent, operation)
	require.NoError(t, err)
	require.Equal(t, snapshot.Version+1, decision.CommitVersion)
	require.Equal(t, cut.TargetGroup, decision.Target().GroupID)
	require.Equal(t, distribution.RouteStateActive, decision.Target().State)
	require.Equal(t, cut.FenceTS, decision.Target().MinWriteTSExclusive)
	require.Equal(t, pair.Source.Exports, decision.Exports)
	retried, err := proposeV4CatalogCommit(ctx, rt, intent, operation)
	require.NoError(t, err)
	require.Equal(t, decision, retried)
	return retried
}

func recoverNativeV4Decision(t *testing.T, source *enablementProtectedNode, job uint64) distribution.MigrationDecision {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	owned, operation, err := source.domain.Admission.Begin(ctx, raftadmission.Catalog)
	require.NoError(t, err)
	defer operation.CancelAndJoin()
	_, err = source.runtime.Engine.LinearizableRead(owned)
	require.NoError(t, err)
	decision, err := readV4CatalogCommit(owned, source.runtime.Store, job)
	require.NoError(t, err)
	require.NoError(t, operation.Finish())
	return decision
}

func testV4OwnershipPublication(t *testing.T, source, target *enablementProtectedNode, decision distribution.MigrationDecision) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	src, dst := nativeV4HistoryTestInternal(source.runtime), nativeV4HistoryTestInternal(target.runtime)
	key := []byte("v4-moved")
	route := decision.Target()
	end := append([]byte{}, key...)
	end = append(end, 0)
	lookup := kv.AppliedGenerationLookup(migrationwire.Codec{})
	_, err := lookup(ctx, target.runtime.Store, route.GroupID, route.RouteID, key, end)
	require.ErrorIs(t, err, kv.ErrRouteCutoverPending)
	testV4RejectsWrongDecisions(t, ctx, src, dst, source.domain.OperationAdmission, target.domain.OperationAdmission, decision)
	catalog := distribution.NewCatalogStore(source.runtime.Store)
	runner := adapter.NewDistributionServer(distribution.NewEngine(), catalog,
		adapter.WithFixedCatalogStore(source.runtime.Store),
		adapter.WithProtectedSplitRecovery(newProtectedV4Recovery(source.runtime, catalog,
			[]*clusterbootstrap.GroupRuntime{source.runtime, target.runtime}), nil),
	)
	require.NoError(t, runner.RunSplitJobRunnerOnce(ctx))
	for _, node := range []*enablementProtectedNode{source, target} {
		meta := testutil.RequireType[store.RaftControlMetadataStore](t, node.runtime.Store)
		got, err := distribution.ParticipantCommit(ctx, meta, decision.Cut.JobID)
		require.NoError(t, err, "the production runner must publish the participant COMMIT")
		require.Equal(t, decision, got)
		retainer := testutil.RequireType[store.MVCCHistoryRetainer](t, node.runtime.Store)
		_, _, held, err := retainer.ReadMVCCHistoryHold(ctx)
		require.NoError(t, err)
		require.False(t, held, "successful publication releases the group-wide hold")
	}
	require.NoError(t, src.PublishV4Ownership(ctx, decision, source.domain.OperationAdmission))
	require.NoError(t, dst.PublishV4Ownership(ctx, decision, target.domain.OperationAdmission))
	resolve := protectedV4AbortResolver(source.runtime)
	require.ErrorIs(t, src.PublishV4Abort(ctx, decision.Cut.JobID, resolve, source.domain.OperationAdmission), store.ErrMigrationOwnership)
	require.ErrorIs(t, dst.PublishV4Abort(ctx, decision.Cut.JobID, resolve, target.domain.OperationAdmission), store.ErrMigrationOwnership)
	owners, ok := source.runtime.Store.(store.MigrationOwnershipStore)
	require.True(t, ok)
	view, err := owners.MigrationServingState(ctx)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(view.Ownership, func(owner store.MigrationOwnershipState) bool {
		return owner.JobID == decision.Cut.JobID && owner.Role == store.MigrationNonOwner
	}))
	binding, err := lookup(ctx, target.runtime.Store, route.GroupID, route.RouteID, key, end)
	require.NoError(t, err)
	meta, ok := target.runtime.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	got, err := binding.GetAt(ctx, meta, key, route.MinWriteTSExclusive)
	require.NoError(t, err)
	require.Equal(t, []byte("held history"), got.Value)
}

func testV4RejectsWrongDecisions(t *testing.T, ctx context.Context, src, dst *adapter.Internal,
	sourceAdmission, targetAdmission kv.OperationAdmission, decision distribution.MigrationDecision,
) {
	t.Helper()
	incomplete := decision
	incomplete.Exports = incomplete.Exports[:len(incomplete.Exports)-1]
	require.ErrorIs(t, src.PublishV4Ownership(ctx, incomplete, sourceAdmission), store.ErrMigrationOwnership)
	require.ErrorIs(t, dst.PublishV4Ownership(ctx, incomplete, targetAdmission), store.ErrMigrationOwnership)
	differentReservation := decision
	differentReservation.Cut.Version--
	require.ErrorIs(t, src.PublishV4Ownership(ctx, differentReservation, sourceAdmission), store.ErrMigrationOwnership)
	require.ErrorIs(t, dst.PublishV4Ownership(ctx, differentReservation, targetAdmission), store.ErrMigrationOwnership)
	substituted := decision
	substituted.Exports = slices.Clone(decision.Exports)
	substituted.Exports[0].Seal[0] ^= 1
	require.ErrorIs(t, src.PublishV4Ownership(ctx, substituted, sourceAdmission), store.ErrMigrationOwnership)
}

func nativeV4CatalogCommitPair(t *testing.T, ctx context.Context, target *enablementProtectedNode, cut distribution.MigrationCut,
	manifestDigest [32]byte, brackets map[[32]byte]nativeV4TransferBracket,
) kv.V4CatalogCommit {
	t.Helper()
	owned, finish, err := target.domain.OperationAdmission(ctx, cut.TargetGroup, kv.AdmissionMaintenance)
	require.NoError(t, err)
	_, err = target.runtime.Engine.LinearizableRead(owned)
	require.NoError(t, err)
	meta, ok := target.runtime.Store.(store.RaftControlMetadataStore)
	require.True(t, ok)
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	require.NoError(t, err)
	require.Equal(t, manifestDigest, manifest.Digest())
	byID := make(map[uint64][32]byte, len(brackets))
	for digest, bracket := range brackets {
		byID[bracket.id] = digest
	}
	pair := kv.V4CatalogCommit{
		Source: distribution.MigrationDecision{Cut: cut, Manifest: manifestDigest},
		Target: distribution.MigrationDecision{Cut: cut, Manifest: manifestDigest},
	}
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		headerDigest, found := byID[entry.BracketID]
		require.True(t, found)
		targetSeal, err := store.ReadV4TargetSeal(owned, meta, cut.JobID, entry.BracketID)
		require.NoError(t, err)
		pair.Source.Exports = append(pair.Source.Exports, distribution.MigrationSeal{
			BracketID: entry.BracketID, Header: headerDigest, Seal: sha256.Sum256(brackets[headerDigest].seal),
		})
		pair.Target.Exports = append(pair.Target.Exports, distribution.MigrationSeal{
			BracketID: entry.BracketID, Header: headerDigest, Seal: sha256.Sum256(targetSeal),
		})
	}
	require.NoError(t, finish(nil))
	return pair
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

func testV4SourceRejectsInsufficientExportCapacity(t *testing.T, ctx context.Context, producer *adapter.Internal,
	admission kv.OperationAdmission, cut distribution.MigrationCut, source kv.V4SourcePreparation, invalid kv.V4SourceExportPlan,
) {
	t.Helper()
	invalid.TargetBrackets = slices.Clone(invalid.TargetBrackets)
	invalid.TargetBrackets[0].Generation = store.GenerationCapacity{}
	_, err := producer.PrepareV4MigrationSource(ctx, cut, source.TargetWatermark, invalid, admission)
	require.ErrorIs(t, err, store.ErrInvalidExportBudget)
}

func checkV4SourceRejectsTargetHolds(t *testing.T, ctx context.Context, producer *adapter.Internal, admission kv.OperationAdmission,
	cut distribution.MigrationCut, source kv.V4SourcePreparation, hold store.MVCCHistoryHold, ceiling kv.V4TargetBracket,
) {
	t.Helper()
	wrongLineage := hold
	wrongLineage.Source.Lineage[0] ^= 1
	_, _, err := producer.PrepareV4MigrationSourceWithCapacity(ctx, cut, source.TargetWatermark, wrongLineage, ceiling, admission)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	for _, activation := range []uint64{0, hold.ConfigurationIndex, hold.PrepareIndex} {
		invalid := hold
		invalid.Source.Index = activation
		_, _, err := producer.PrepareV4MigrationSourceWithCapacity(ctx, cut, source.TargetWatermark, invalid, ceiling, admission)
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
	}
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

func stageTestV4HistoryParticipant(t *testing.T, artifacts string, groupID uint64, reopenRoutes int, prepared ...func(string, string, noderuntime.GroupSpec)) (start, reopen func() *enablementProtectedNode) {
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
	source.dir = enablementLegacyCut(t, base, group)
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
	for _, expose := range prepared {
		expose(base, source.configDir, group)
	}
	reopen = func() *enablementProtectedNode {
		return enablementStartProtectedWithRoutes(t, base, source.configDir, group, reopenRoutes)
	}
	provision := filepath.Join(artifacts, "v2-recovery")
	require.NoError(t, os.MkdirAll(provision, 0700))
	t.Setenv(mvccRecoveryProvisionDirEnv, provision)
	start = func() *enablementProtectedNode {
		t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
		node := enablementStartProtected(t, base, source.configDir, group)
		publishLearnerTestMVCCActivation(t, node, &trust, artifacts)
		enableScopedActivationTestFences(t, node)
		publishTestV4HistoryActivation(t, node, trust)
		stop := node.close
		node.close = sync.OnceFunc(func() {
			stop()
			require.NoError(t, provisionOfflineMVCCRecovery(t.Context(), source.dir, provision, source.id, offlineMVCCKeys{}, source.configDir))
		})
		return node
	}
	return start, reopen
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
	applied := waitForScopedMigrationProposalCut(t, st, rt.Engine)
	stale := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied)
	frame, err := kv.MarshalMigrationDrainPublication(stale)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	_, err = st.ReadMigrationDrainInventory(ctx)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	applied = waitForScopedMigrationProposalCut(t, st, rt.Engine)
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
	applied = waitForScopedMigrationProposalCut(t, st, rt.Engine)
	testRejectRegressingMigrationDrain(t, ctx, rt, st, configuration, trust, key, member, applied+1)
	applied = waitForScopedMigrationProposalCut(t, st, rt.Engine)
	replacement := signedScopedActivationTestArtifact(t, ctx, st, configuration, trust, key, member, applied+1)
	frame, err = kv.MarshalMigrationDrainPublication(replacement)
	require.NoError(t, err)
	require.NoError(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame))
	frame, err = kv.MarshalRouteScopedMigrationActivation(published.Activation)
	require.NoError(t, err)
	require.ErrorIs(t, applyScopedMigrationProposal(ctx, rt, rt.Engine, frame), kv.ErrMigrationActivationCutChanged)
	applied = waitForScopedMigrationProposalCut(t, st, rt.Engine)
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
	applied = waitForScopedMigrationProposalCut(t, st, rt.Engine)
	policy, err := kv.LoadAppliedBootstrapPolicy(ctx, st, raftbootstrap.Identity{Cluster: p.Inventory.Lineage, Group: p.Inventory.Group}, applied)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRouteVersion, policy.Version)
}

func waitForScopedMigrationProposalCut(t *testing.T, st scopedMigrationActivationStore, engine raftengine.Engine) uint64 {
	t.Helper()
	var applied uint64
	// A proposal can report its result before the engine mirrors the durable
	// applied index. Sign a new artifact only after both views agree.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var err error
		applied, err = scopedMigrationProposalCut(st, engine)
		assert.NoError(c, err)
	}, enablementE2EWait, 10*time.Millisecond)
	return applied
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
