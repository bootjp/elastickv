package server

import (
	"bytes"
	"context"
	"crypto"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func protectedTSOFixture(t *testing.T, dir string) (*clusterbootstrap.GroupBootstrapSpec, *clusterbootstrap.BootstrapDomain, raftbootstrap.PolicyRecord) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0700))
	raw := bootstrapConfigFixture(t)
	raw.Local = etcd.DeriveNodeID("n1")
	raw.Members[0].ID = raw.Local
	raw.Members[0].Groups = []uint64{noderuntime.DedicatedTSORaftGroupID}
	config, err := clusterbootstrap.BuildBootstrapPeerConfig(raw)
	require.NoError(t, err)
	intent := raftbootstrap.Intent{Identity: raftbootstrap.Identity{Cluster: config.Local.Cluster, Group: noderuntime.DedicatedTSORaftGroupID},
		BaselineKind: raftbootstrap.Accepted, Minimum: raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1},
		Floor: raftbootstrap.Floor{ActivationIndex: 2, Generation: 1},
		Baseline: raftbootstrap.Configuration{Index: 1, State: raftbootstrap.ConfState{Voters: []uint64{config.Local.Member}},
			Members: []raftbootstrap.Member{{ID: config.Local.Member, Address: config.Local.Address, PublicKeyDigest: config.Local.Key}}}}
	digest, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	require.NoError(t, err)
	policy := raftbootstrap.PolicyRecord{Version: 1, Identity: intent.Identity, BaselineDigest: digest,
		Minimum: intent.Minimum, ActivationIndex: 2, Generation: 1, LastConfigurationIndex: 1, Configuration: intent.Baseline}
	files := raftbootstrap.NewStore(dir)
	projection := raftbootstrap.Policy{Identity: intent.Identity, BaselineDigest: digest, Minimum: intent.Minimum, Floor: intent.Floor}
	require.NoError(t, files.Publish(intent, raftbootstrap.Evidence{Identity: &intent.Identity, BaselineDigest: &digest, RaftState: raftbootstrap.Intact, Policy: &projection}))
	domain, err := clusterbootstrap.NewBootstrapDomain(intent.Identity.Cluster, []noderuntime.GroupSpec{{ID: noderuntime.DedicatedTSORaftGroupID}, {ID: 1}}, noderuntime.BootstrapEncryptionRequest{})
	require.NoError(t, err)
	t.Cleanup(domain.Admission.Close)
	return &clusterbootstrap.GroupBootstrapSpec{Config: config, Files: files, Intent: intent, Dir: dir, Domain: domain}, domain, policy
}

func seedProtectedTSO(t *testing.T, st store.MVCCStore, policy raftbootstrap.PolicyRecord) *kv.TSOStateMachine {
	t.Helper()
	backing, ok := st.(kv.TSODurableBacking)
	require.True(t, ok)
	sm, err := kv.NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	require.NoError(t, sm.ApplyConfigurationWithControl(t.Context(), 1, nil))
	key, err := kv.BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.Nil(t, sm.ApplyWithControl(t.Context(), 2, nil, func(ctx context.Context, metadata store.RaftControlMetadataStore) error {
		return metadata.StageRaftControlMetadata(ctx, key, raw)
	}))
	require.NoError(t, sm.SetDurableAppliedIndex(7))
	return sm
}

func protectedTSOStore(t *testing.T) store.MVCCStore {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	return st
}

func TestProtectedTSOPolicyRecoveryUsesDurableBacking(t *testing.T) {
	t.Parallel()
	spec, _, policy := protectedTSOFixture(t, t.TempDir())
	st := protectedTSOStore(t)
	seedProtectedTSO(t, st, policy)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, policy.Identity)
	require.NoError(t, err)
	got, err := sm.PolicyLoader()(t.Context(), policy.Identity, 7)
	require.NoError(t, err)
	wantBytes, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	gotBytes, err := raftbootstrap.MarshalPolicyRecord(got)
	require.NoError(t, err)
	require.Equal(t, wantBytes, gotBytes)
	require.NoError(t, sm.RecordAppliedNamespaceConfiguration(1, []uint64{spec.Config.Local.Member}))
	require.NoError(t, sm.RecoverNamespaceConfiguration(7, []uint64{spec.Config.Local.Member}))
	require.ErrorIs(t, sm.RecoverNamespaceConfiguration(8, []uint64{spec.Config.Local.Member}), raftbootstrap.ErrInconsistent)
	require.Error(t, sm.RecoverNamespaceConfiguration(7, []uint64{spec.Config.Local.Member + 1}))
	require.Error(t, sm.RecordAppliedNamespaceConfiguration(8, []uint64{spec.Config.Local.Member}))
	require.Error(t, sm.RecoverNamespaceConfiguration(0, []uint64{spec.Config.Local.Member}))
	_, err = sm.PolicyLoader()(t.Context(), policy.Identity, 6)
	require.Error(t, err, "native boundary must equal durable applied index")
	wrong := policy.Identity
	wrong.Cluster[0]++
	_, err = sm.PolicyLoader()(t.Context(), wrong, 7)
	require.Error(t, err)
	expected := etcd.WALIdentity{Identity: policy.Identity, NodeID: spec.Config.Local.Member, BaselineDigest: policy.BaselineDigest}
	require.ErrorIs(t, clusterbootstrap.ValidateProtectedTSORecovery(sm, expected, etcd.RecoveredState{}), etcd.ErrWALIdentity)
}

func TestProtectedTSORejectsMissingOrInconsistentState(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"empty", "policy-only", "scalars-only", "configuration-mismatch"} {
		t.Run(kind, func(t *testing.T) {
			_, _, policy := protectedTSOFixture(t, t.TempDir())
			st := protectedTSOStore(t)
			backing, ok := st.(kv.TSODurableBacking)
			require.True(t, ok)
			switch kind {
			case "empty":
			case "policy-only":
				key, err := kv.BootstrapPolicyMetadataKey(policy.Identity)
				require.NoError(t, err)
				raw, err := raftbootstrap.MarshalPolicyRecord(policy)
				require.NoError(t, err)
				require.NoError(t, backing.ApplyRaftEntry(t.Context(), 7, func(ctx context.Context) error {
					return backing.StageRaftControlMetadata(ctx, key, raw)
				}))
			case "scalars-only":
				sm, err := kv.NewDurableTSOStateMachine(nil, backing)
				require.NoError(t, err)
				require.NoError(t, sm.SetDurableAppliedIndex(7))
			case "configuration-mismatch":
				sm := seedProtectedTSO(t, st, policy)
				require.NoError(t, sm.ApplyConfigurationWithControl(t.Context(), 8, nil))
			}
			_, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, policy.Identity)
			require.Error(t, err)
		})
	}
}

func TestProtectedTSOFactoryNeverAutoMigrates(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := noderuntime.GroupDataDir(base, "n1", noderuntime.DedicatedTSORaftGroupID, true)
	spec, domain, _ := protectedTSOFixture(t, dir)
	group := noderuntime.GroupSpec{ID: noderuntime.DedicatedTSORaftGroupID, Address: spec.Config.Local.Address}
	factory := etcd.NewFactory(etcd.FactoryConfig{})
	runtime, shard, err := clusterbootstrap.BuildProtectedDedicatedTSOGroup("n1", group, base, true, false, false,
		nil, nil, factory, nil, nil, spec, domain, nil, nil)
	require.ErrorContains(t, err, "explicitly migrated control store")
	require.Nil(t, runtime)
	require.Nil(t, shard)
	require.NoDirExists(t, filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName))
	_, _, err = clusterbootstrap.BuildProtectedDedicatedTSOGroup("n1", group, base, true, false, false,
		nil, nil, factory, nil, nil, nil, domain, nil, nil)
	require.Error(t, err)
	_, _, err = clusterbootstrap.BuildProtectedDedicatedTSOGroup("n1", group, base, true, false, false,
		nil, nil, factory, nil, nil, spec, nil, nil, nil)
	require.Error(t, err)
	_, _, err = clusterbootstrap.BuildProtectedDedicatedTSOGroup("n1", group, base, true, false, false,
		nil, nil, nil, nil, nil, spec, domain, nil, nil)
	require.Error(t, err)
	servers := []raftengine.Server{{ID: "wrong-node", Address: group.Address}}
	_, _, err = clusterbootstrap.BuildProtectedDedicatedTSOGroup("wrong-node", group, base, false, true, false,
		servers, servers, factory, kv.NewHLC(), protectedTSOTestObserver{}, spec, domain,
		[]string{"/explicit/public/method"}, nil, store.WithSSTIngestSnapshots(true))
	require.Error(t, err)
}

type protectedTSOTestObserver struct{}

func (protectedTSOTestObserver) ObserveProposalFailure() {}

func TestProtectedTSOFactoryRejectsEmptyControlDatabase(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := noderuntime.GroupDataDir(base, "n1", noderuntime.DedicatedTSORaftGroupID, true)
	spec, domain, _ := protectedTSOFixture(t, dir)
	path := filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName)
	st, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	factory := etcd.NewFactory(etcd.FactoryConfig{})
	group := noderuntime.GroupSpec{ID: noderuntime.DedicatedTSORaftGroupID, Address: spec.Config.Local.Address}
	_, _, err = clusterbootstrap.BuildProtectedDedicatedTSOGroup("n1", group, base, true, false, false,
		nil, nil, factory, nil, nil, spec, domain, nil, nil)
	require.Error(t, err)
	// A failed constructor releases the DB lock and never imports scalar state.
	st, err = store.NewPebbleStore(path)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	_, err = os.Stat(filepath.Join(dir, "wal"))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir, "member", "wal"))
	require.True(t, os.IsNotExist(err))
}

func TestProtectedTSOStartupRegistersSharedDomain(t *testing.T) {
	t.Parallel()
	spec, domain, policy := protectedTSOFixture(t, t.TempDir())
	st := protectedTSOStore(t)
	seedProtectedTSO(t, st, policy)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, policy.Identity)
	require.NoError(t, err)
	transport := etcd.NewGRPCTransport([]etcd.Peer{{ID: "n1", NodeID: spec.Config.Local.Member, Address: spec.Config.Local.Address}})
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	setup := clusterbootstrap.NewProtectedTSOStartup(spec, st, sm, domain, nil)
	startup, err := setup(raftengine.FactoryConfig{GroupID: noderuntime.DedicatedTSORaftGroupID, LocalID: "n1", LocalAddress: spec.Config.Local.Address}, transport)
	require.NoError(t, err)
	t.Cleanup(startup.Close)
	require.Same(t, domain.Admission, startup.NativeAdmission)
	require.NotNil(t, domain.Owners[noderuntime.DedicatedTSORaftGroupID])
	require.False(t, startup.PublicReady())
	require.ErrorIs(t, startup.RecoveredAdmission(etcd.RecoveredState{}), etcd.ErrWALIdentity)
	require.False(t, startup.PublicReady())
}

func preparedTSOFixture(t *testing.T, commit uint64) (*clusterbootstrap.GroupBootstrapSpec, *clusterbootstrap.BootstrapDomain, store.MVCCStore, kv.PreparedBootstrapActivation) {
	t.Helper()
	spec, domain, _ := protectedTSOFixture(t, t.TempDir())
	st := protectedTSOStore(t)
	backing, ok := st.(kv.TSODurableBacking)
	require.True(t, ok)
	legacy := kv.NewTSOStateMachine(nil)
	require.Nil(t, legacy.Apply(binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), 42)))
	snapshot, err := legacy.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snapshot.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	state, err := kv.NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	require.NoError(t, state.InitializeLegacyControl(t.Context(), commit, 1, &image, nil))
	baseline, err := state.ScalarBaseline(commit, 1)
	require.NoError(t, err)
	c := raftbootstrap.BaselineContext{Version: raftbootstrap.BaselineVersion, Identity: spec.Intent.Identity,
		OperationID: raftbootstrap.OperationID{9}, Configuration: spec.Intent.Baseline, Minimum: spec.Intent.Minimum,
		CommitIndex: commit, CommitTerm: 1, Watermark: 42, DataDigest: baseline.DataDigest}
	configurationDigest, err := raftbootstrap.ConfigurationDigest(c.Configuration)
	require.NoError(t, err)
	signer, ok := spec.Config.ClientTLS.Certificates[0].PrivateKey.(crypto.Signer)
	require.True(t, ok)
	probe, err := raftbootstrap.SignBaselineProbe(raftbootstrap.BaselineProbe{BaselineContext: c,
		Evidence: raftbootstrap.BaselineMemberEvidence{MemberID: spec.Config.Local.Member,
			CommitIndex: commit, CommitTerm: 1, AppliedIndex: commit, LastLogIndex: commit, ConfigurationDigest: configurationDigest,
			NativeStateDigest: raftbootstrap.Digest{7}, DataDigest: c.DataDigest, Watermark: c.Watermark}}, signer)
	require.NoError(t, err)
	manifest := raftbootstrap.BaselineManifest{BaselineContext: c, Members: []raftbootstrap.BaselineMemberEvidence{probe.Evidence}}
	digest, err := raftbootstrap.BaselineManifestDigest(manifest)
	require.NoError(t, err)
	prepared := kv.PreparedBootstrapActivation{Probe: probe, ManifestDigest: digest}
	require.NoError(t, kv.StagePreparedBootstrapActivation(t.Context(), backing, c.Identity, prepared))
	return spec, domain, st, prepared
}

func TestPreparedTSOExplicitFirstActivation(t *testing.T) {
	t.Parallel()
	spec, _, st, prepared := preparedTSOFixture(t, 7)
	c := prepared.Probe.BaselineContext
	configurationDigest := prepared.Probe.Evidence.ConfigurationDigest
	manifest := raftbootstrap.BaselineManifest{BaselineContext: c, Members: []raftbootstrap.BaselineMemberEvidence{prepared.Probe.Evidence}}
	proof := func(context.Context) (kv.BootstrapActivationNativeProof, error) {
		return kv.BootstrapActivationNativeProof{Identity: c.Identity, Configuration: c.Configuration}, nil
	}
	unready, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, c.Identity)
	require.NoError(t, err, "prepared state may proceed to native v2 verification")
	_, err = unready.PolicyLoader()(t.Context(), c.Identity, 7)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "no synthetic policy is created")
	require.NoError(t, unready.RecoverNamespaceConfiguration(7, []uint64{spec.Config.Local.Member}))
	require.Error(t, unready.RecoverNamespaceConfiguration(7, []uint64{spec.Config.Local.Member + 1}))
	sm, err := clusterbootstrap.NewPreparedTSOStateMachine(st, nil, c.Identity, nil)
	require.NoError(t, err)
	preparedSnapshot := tsoPreflightCandidate(t, sm, c.Identity, 10, "", 42)
	command := raftbootstrap.ActivationCommand{Manifest: manifest, Witness: raftbootstrap.Witness{
		Cluster: c.Identity.Cluster, Group: c.Identity.Group, ConfigurationIndex: 1, ConfigurationDigest: configurationDigest}}
	preparedImage, err := store.ProbeBootstrapBaseline(t.Context(), st)
	require.NoError(t, err)
	signer, ok := spec.Config.ClientTLS.Certificates[0].PrivateKey.(crypto.Signer)
	require.True(t, ok)
	ack, err := raftbootstrap.SignPreparedMemberAck(raftbootstrap.PreparedMemberAck{MemberID: spec.Config.Local.Member,
		ManifestDigest: prepared.ManifestDigest, Minimum: c.Minimum, PreparedStateDigest: raftbootstrap.Digest(preparedImage.DataDigest)}, manifest, signer)
	require.NoError(t, err)
	command.Readiness = raftbootstrap.PreparedCertificate{ManifestDigest: prepared.ManifestDigest, Members: []raftbootstrap.PreparedMemberAck{ack}}
	payload, err := raftbootstrap.EncodeActivationCommand(command)
	require.NoError(t, err)
	changes, err := sm.ApplyChangesAdmission(payload)
	require.NoError(t, err)
	require.True(t, changes)
	sm.SetApplyNativeConfiguration(raftengine.NativeConfiguration{Index: 1, Voters: []uint64{spec.Config.Local.Member},
		Members: []raftengine.NativeConfigurationMember{{ID: spec.Config.Local.Member, Address: spec.Config.Local.Address}}})
	sm.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(8, 2, 0, payload))
	result := sm.Apply(payload)
	sm.ClearApplyEntryIdentity()
	receipt, ok := result.(raftbootstrap.ActivationReceipt)
	require.True(t, ok)
	require.Equal(t, raftbootstrap.ActivationReceiptApplied, receipt.Verdict)
	policy, err := kv.LoadAppliedBootstrapPolicy(t.Context(), st, c.Identity, 8)
	require.NoError(t, err)
	require.Equal(t, uint64(8), policy.ActivationIndex)
	require.Equal(t, uint64(42), sm.AllocationFloor())
	t.Run("prepared snapshot cannot erase activation", func(t *testing.T) {
		spec.Dir = t.TempDir()
		spec.Files = raftbootstrap.NewStore(spec.Dir)
		intent := spec.Intent
		intent.Floor = raftbootstrap.Floor{ActivationIndex: policy.ActivationIndex, Generation: policy.Generation}
		projection := raftbootstrap.Policy{Identity: c.Identity, BaselineDigest: policy.BaselineDigest, Minimum: c.Minimum, Floor: intent.Floor}
		require.NoError(t, spec.Files.Publish(intent, raftbootstrap.Evidence{Identity: &c.Identity, BaselineDigest: &policy.BaselineDigest, RaftState: raftbootstrap.Intact, Policy: &projection}))
		spec.Intent.Floor = raftbootstrap.Floor{} // startup's pre-activation view
		checkTSOPreparedPreflight(t, spec, st, preparedSnapshot, kv.ErrTSODurableBacking)
		require.ErrorIs(t, sm.RestoreAt(10, bytes.NewReader(preparedSnapshot)), kv.ErrTSODurableBacking)
		require.NoError(t, kv.ValidateRecoveredActivationReceipt(t.Context(), requireRestartType[kv.BootstrapMetadataReader](t, st), prepared, 8, receipt.Entry))
	})
	changes, err = sm.ApplyChangesAdmission(payload)
	require.NoError(t, err)
	require.False(t, changes, "already-active rejection must not revoke healthy sessions")
	_, err = clusterbootstrap.NewProtectedTSOStateMachine(st, nil, c.Identity)
	require.NoError(t, err)
	_, err = clusterbootstrap.NewPreparedTSOStateMachine(st, nil, c.Identity, proof)
	require.Error(t, err, "explicit preparation cannot replace active policy")

	t.Run("active checkpoint after committed no-op", func(t *testing.T) {
		vote, err := raftbootstrap.SignSlotVote(receipt, spec.Config.Local.Member, signer)
		require.NoError(t, err)
		command.Proof = &raftbootstrap.SlotProof{Receipt: receipt, Votes: []raftbootstrap.SlotVote{vote}}
		publication, err := raftbootstrap.EncodeActivationCommand(command)
		require.NoError(t, err)
		sm.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(9, 2, 0, publication))
		published := requireRestartType[raftbootstrap.ActivationReceipt](t, sm.Apply(publication))
		sm.ClearApplyEntryIdentity()
		require.Equal(t, raftbootstrap.ActivationReceiptAlreadyActive, published.Verdict)
		sm.BindPreparation(prepared.ManifestDigest, t.TempDir())
		// A missing validator fails after guarded capture. The backing's
		// Close at cleanup also checks for leaked Pebble snapshots.
		snap, err := sm.CaptureOwnerSnapshotAt(10)
		require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
		require.Nil(t, snap)
		called := false
		sm.BindCheckpointPolicyValidator(func(rows kv.BootstrapMetadataReader, p kv.PreparedBootstrapActivation, live raftbootstrap.PolicyRecord, cut uint64) error {
			called = true
			require.EqualValues(t, 11, cut)
			return kv.ValidateGenerationOnePolicy(t.Context(), rows, p.Probe.BaselineContext, live, cut)
		})
		snap, err = sm.CaptureOwnerSnapshotAt(11)
		require.NoError(t, err)
		defer func() { require.NoError(t, snap.Close()) }()
		require.True(t, called)
		_, err = snap.WriteTo(io.Discard)
		require.NoError(t, err)
	})
}

func TestPreparedTSOCheckpointAfterNoOp(t *testing.T) {
	spec, _, st, prepared := preparedTSOFixture(t, 7)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, spec.Intent.Identity)
	require.NoError(t, err)
	sm.BindPreparation(prepared.ManifestDigest, spec.Dir)
	snap, err := sm.CaptureOwnerSnapshotAt(8)
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	dst := requireRestartType[kv.TSODurableBacking](t, protectedTSOStore(t))
	require.NoError(t, kv.RestoreTSOControlBacking(dst, 8, &image))

	snap, err = sm.CaptureOwnerSnapshotAt(7)
	require.ErrorIs(t, err, kv.ErrTSODurableBacking)
	require.Nil(t, snap)
	// Advance only the backing marker. The scalar is still at 8.
	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(9))
	snap, err = sm.CaptureOwnerSnapshotAt(10)
	require.ErrorIs(t, err, kv.ErrTSODurableBacking)
	require.Nil(t, snap)
}

func TestTSOPreparedImageBelowPersistedActivationFloor(t *testing.T) {
	spec, _, st, _ := preparedTSOFixture(t, 7)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, spec.Intent.Identity)
	require.NoError(t, err)
	spec.Intent.Floor = raftbootstrap.Floor{}
	image := tsoPreflightCandidate(t, sm, spec.Intent.Identity, 10, "", 42)
	checkTSOPreparedPreflight(t, spec, st, image, raftbootstrap.ErrInconsistent)
}

func TestTSOV1ReceiveChecksWALBaselineWithMatchingLocalPolicy(t *testing.T) {
	spec, _, policy := protectedTSOFixture(t, t.TempDir())
	policy.BaselineDigest[0] ^= 1
	st := protectedTSOStore(t)
	state := seedProtectedTSO(t, st, policy)
	image := tsoPreflightCandidate(t, state, policy.Identity, 10, "", 0)
	checkTSOPreparedPreflight(t, spec, st, image, raftbootstrap.ErrInconsistent)
}

func checkTSOPreparedPreflight(t *testing.T, spec *clusterbootstrap.GroupBootstrapSpec, st store.MVCCStore, image []byte, want error) {
	t.Helper()
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, spec.Intent.Identity)
	require.NoError(t, err)
	peers := []etcd.Peer{{ID: "n1", NodeID: spec.Config.Local.Member, Address: spec.Config.Local.Address}}
	transport := etcd.NewGRPCTransport(peers)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	startup, err := clusterbootstrap.NewProtectedTSOStartup(spec, st, sm, spec.Domain, nil)(
		raftengine.FactoryConfig{DataDir: spec.Dir, LocalID: "n1", LocalAddress: spec.Config.Local.Address}, transport)
	require.NoError(t, err)
	t.Cleanup(startup.Close)
	require.ErrorIs(t, startup.ValidateReceivedSnapshot(peers, etcd.SnapshotCut{Index: 10, Term: 2}, bytes.NewReader(image)), want)
}

func TestPreparedTSORecoveryRejectsFreshNativeSource(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"v1", "v2", "wrong-v2"} {
		t.Run(version, func(t *testing.T) {
			spec, domain, st, prepared := preparedTSOFixture(t, 1)
			sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, spec.Intent.Identity)
			require.NoError(t, err)
			expected := etcd.WALIdentity{Identity: spec.Intent.Identity, NodeID: spec.Config.Local.Member,
				BaselineDigest: prepared.Probe.Evidence.ConfigurationDigest}
			if version == "v2" {
				expected.PreparationDigest = prepared.ManifestDigest
			}
			if version == "wrong-v2" {
				expected.PreparationDigest = raftbootstrap.Digest{99}
			}
			dir := t.TempDir()
			called := false
			engine, err := etcd.Open(t.Context(), etcd.OpenConfig{GroupID: noderuntime.DedicatedTSORaftGroupID,
				NodeID: spec.Config.Local.Member, LocalID: "n1", LocalAddress: spec.Config.Local.Address,
				DataDir: dir, Bootstrap: true, StateMachine: sm, NativeIdentity: &expected, NativeAdmission: domain.Admission,
				RecoveredAdmission: func(state etcd.RecoveredState) error {
					called = true
					return clusterbootstrap.ValidateProtectedTSORecovery(sm, expected, state)
				}})
			if engine != nil {
				require.NoError(t, engine.Close())
			}
			require.False(t, called, "fresh state must refuse before publishing native recovery")
			if version == "v1" {
				require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
				require.ErrorContains(t, err, "checkpoint preparation differs from WAL identity")
			} else {
				require.ErrorIs(t, err, etcd.ErrWALIdentity)
			}
			segments, globErr := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
			require.NoError(t, globErr)
			require.Empty(t, segments, "a failed bootstrap must not create a WAL")
			key, keyErr := kv.BootstrapPolicyMetadataKey(spec.Intent.Identity)
			require.NoError(t, keyErr)
			metadata, ok := st.(store.RaftControlMetadataStore)
			require.True(t, ok)
			_, err = metadata.ReadRaftControlMetadata(t.Context(), key)
			require.ErrorIs(t, err, store.ErrKeyNotFound, "prepared recovery must not install P")
		})
	}
}
