package etcd

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

type protectedMVCCFixture struct {
	Manifest   raftbootstrap.BaselineManifest
	Key        []byte
	Activation store.MVCCActivation
}

const protectedMVCCFixtureFile = "test-protected-mvcc-fixture"

func TestMVCCProtectedBaselineStartsAndMigratesBeforeIngress(t *testing.T) {
	root := t.TempDir()
	prepareProtectedMVCCFixture(t, root)
	openProtectedMVCCFixture(t, root, false)
	openProtectedMVCCFixture(t, root, false)
}

func TestMVCCProtectedBaselineRejectsPreActivationImage(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	root := t.TempDir()
	prepareProtectedMVCCReplayFixture(t, root, true)
	_, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(root, "raft", "fsm.db"))
	require.ErrorContains(t, err, "no durable activation")
}

func TestMVCCProtectedMigrationPowerCut(t *testing.T) {
	root := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	switch os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT") {
	case "cut":
		require.NotEmpty(t, root)
		require.NoError(t, os.MkdirAll(root, 0o700))
		prepareProtectedMVCCFixture(t, root)
		openProtectedMVCCFixture(t, root, true)
		t.Fatal("protected FSM did not reach the power interruption boundary")
	case "verify":
		require.NotEmpty(t, root)
		openProtectedMVCCFixture(t, root, false)
	default:
		t.Skip("requires an external power interruption controller")
	}
}

func prepareProtectedMVCCFixture(t *testing.T, root string) {
	t.Helper()
	prepareProtectedMVCCReplayFixture(t, root, false)
}

func prepareProtectedMVCCReplayFixture(t *testing.T, root string, replay bool, beforeSigning ...func(*testing.T, store.MVCCStore, protectedMVCCFixture)) {
	t.Helper()
	ctx := t.Context()
	dir, provision := filepath.Join(root, "raft"), filepath.Join(root, "external")
	require.NoError(t, os.MkdirAll(provision, 0o700))
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	const group = 7
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, group)), nil)
	cfg.Bootstrap, cfg.GroupID = true, group
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	writeSnapshotCrashValue(t, engine, "before-protected-migration", 10)
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())

	pub, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)
	identity := raftbootstrap.Identity{Group: group, Cluster: [16]byte{7}}
	member := raftbootstrap.Member{ID: cfg.NodeID, Address: cfg.LocalAddress, PublicKeyDigest: sha256.Sum256(pubDER)}
	offline, err := AcquireOfflineBaselineOwnership(dir)
	require.NoError(t, err)
	probe := func(ctx context.Context) (out BaselineStoreProof, err error) {
		return probeProtectedTestStore(ctx, filepath.Join(dir, "fsm.db"))
	}
	observation, err := ObserveOfflineBaseline(ctx, OfflineBaselineObservationOptions{DataDir: dir, Identity: identity,
		OperationID: [16]byte{9}, Minimum: raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1},
		MemberID: member.ID, Members: []raftbootstrap.Member{member}, ProbeStore: probe, Ownership: offline})
	require.NoError(t, err)
	signed, err := raftbootstrap.SignBaselineProbe(observation, signer)
	require.NoError(t, err)
	manifest := raftbootstrap.BaselineManifest{BaselineContext: signed.BaselineContext, Members: []raftbootstrap.BaselineMemberEvidence{signed.Evidence}}
	opts := OfflineBaselineOptions{DataDir: dir, MemberID: member.ID, Expected: signed.BaselineContext, Ownership: offline, ProbeStore: probe}
	opts.Preparation = &BaselinePreparationCallbacks{MutablePaths: []string{raftbootstrap.IntentFile, raftbootstrap.MarkerFile},
		StagePreparation: func(_ context.Context, input BaselinePreparationContext) error {
			return stageOfflineTestRequiredIntent(input)
		},
		VerifyPreparedStore: func(ctx context.Context, _ BaselinePreparationContext) (BaselinePreparedStoreProof, error) {
			proof, err := probe(ctx)
			return BaselinePreparedStoreProof{Baseline: proof, PreparedDataDigest: proof.DataDigest}, err
		},
	}
	_, err = PrepareOfflineBaseline(ctx, opts, manifest)
	require.NoError(t, err)
	_, err = ResumeOfflineBaseline(ctx, opts, manifest)
	require.NoError(t, err)
	require.NoError(t, offline.Close())
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	archive, err := VerifyMVCCProtectedBaseline(ctx, dir, owner, signed.BaselineContext, manifest, member.ID)
	require.NoError(t, err)
	id := archive.Identity()
	st, err = store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	cfg.NativeIdentity, cfg.NativeAdmission, cfg.directoryOwnership, cfg.Bootstrap = &id, fixtureNativeAdmission{}, owner, false
	cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, group), testMVCCActivationAuthorizer())
	engine, err = Open(ctx, cfg)
	require.NoError(t, err)
	var base []byte
	var applied uint64
	if replay {
		applied = writeSnapshotCrashValue(t, engine, "protected v1 checkpoint", 20).CommitIndex
		base = readMVCCStartupBase(t, st)
	}
	conf, _, valid := engine.NativeConfigurationSnapshot()
	require.True(t, valid)
	command := kv.MVCCActivationCommand{Group: group, Lineage: identity.Cluster, Configuration: conf,
		Authorization: []byte("test-all-members-and-drained-jobs")}
	payload, err := kv.MarshalMVCCActivationCommand(command)
	require.NoError(t, err)
	result, err := engine.Propose(ctx, payload)
	require.NoError(t, err)
	a, ok := result.Response.(store.MVCCActivation)
	require.True(t, ok, "activation response: %v", result.Response)
	// Include test policy records in the authenticated image.
	for _, seed := range beforeSigning {
		seed(t, st, protectedMVCCFixture{Manifest: manifest, Key: signer, Activation: a})
	}
	if replay {
		require.Less(t, applied, a.Index)
		require.Greater(t, writeSnapshotCrashValue(t, engine, "protected v2 suffix", 30).CommitIndex, a.Index)
	}
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())
	entry := raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}
	require.NoError(t, ProvisionProtectedMVCCRecovery(ctx, dir, provision, owner, archive, entry, MVCCRecoveryEncryption{}))
	if replay {
		rewindMVCCStartupBase(t, filepath.Join(dir, "fsm.db"), base, applied)
	} else {
		recovery, err := OpenMVCCRecovery(dir, provision, id.Identity.Group, id.NodeID, owner)
		require.NoError(t, err)
		der, err := x509.MarshalPKIXPublicKey(signer.Public())
		require.NoError(t, err)
		scope := store.ProtectedMVCCMigrationScope{Identity: id.Identity, Replica: id.NodeID, SignerPin: sha256.Sum256(der), BaselineManifest: id.PreparationDigest, BaselineData: manifest.DataDigest, BaselineCommit: manifest.CommitIndex}
		require.NoError(t, store.SignProtectedV2Cut(ctx, filepath.Join(dir, "fsm.db"), nil, store.WithProtectedMVCCMigration(scope, signer), func(a store.MVCCActivation, index uint64) ([32]byte, error) {
			return recovery.VerifyProvisionedCut(ctx, MVCCRecoveryEncryption{}, a.Group, raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}, index, a.Lineage)
		}))
	}
	require.NoError(t, writeMVCCWALJournalRecord(root, protectedMVCCFixtureFile, protectedMVCCFixture{Manifest: manifest, Key: signer, Activation: a}))
}

func probeProtectedTestStore(ctx context.Context, path string) (out BaselineStoreProof, err error) {
	comparer, err := store.OfflineMVCCComparer(path)
	if err != nil {
		return out, errors.WithStack(err)
	}
	db, err := pebble.Open(path, &pebble.Options{ReadOnly: true, Comparer: comparer, ErrorIfNotExists: true})
	if err != nil {
		return out, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	snapshot := db.NewSnapshot()
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	p, err := store.ProbeBootstrapBaselineSnapshot(ctx, snapshot)
	return BaselineStoreProof{AppliedIndex: p.AppliedIndex, ConfigurationIndex: p.ConfigurationIndex,
		Watermark: p.Watermark, DataDigest: p.DataDigest}, err
}

func openProtectedMVCCFixture(t *testing.T, root string, cut bool) {
	t.Helper()
	withProtectedMVCCFixture(t, root, cut, nil, nil)
}

func withProtectedMVCCFixture(t *testing.T, root string, cut bool,
	configure func(OpenConfig, raftengine.StateMachine, store.MVCCStore, protectedMVCCFixture) OpenConfig,
	use func(*Engine, store.MVCCStore),
) {
	t.Helper()
	ctx := t.Context()
	dir, provision := filepath.Join(root, "raft"), filepath.Join(root, "external")
	var fixture protectedMVCCFixture
	require.NoError(t, readMVCCWALJournalRecord(root, protectedMVCCFixtureFile, &fixture))
	signer := ed25519.PrivateKey(fixture.Key)
	manifest := fixture.Manifest
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	archive, err := VerifyMVCCProtectedBaseline(ctx, dir, owner, manifest.BaselineContext, manifest, 1)
	require.NoError(t, err)
	native := archive.Identity()
	recovery, err := OpenMVCCRecovery(dir, provision, native.Identity.Group, native.NodeID, owner)
	require.NoError(t, err)
	require.NoError(t, recovery.VerifyProtectedBaseline(archive))
	signerDER, err := x509.MarshalPKIXPublicKey(signer.Public())
	require.NoError(t, err)
	scope := store.ProtectedMVCCMigrationScope{Identity: native.Identity, Replica: native.NodeID,
		SignerPin: sha256.Sum256(signerDER), BaselineManifest: native.PreparationDigest,
		BaselineData: manifest.DataDigest, BaselineCommit: manifest.CommitIndex}
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"), store.WithProtectedMVCCMigration(scope, signer))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	var backend = st
	if cut {
		backend = mvccCutAfterSwap{testutil.RequireType[mvccStartupPowerStore](t, st)}
	}
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, index uint64) ([32]byte, error) {
		return recovery.VerifyStartup(a.Group, a.Index, a.Term, index, a.Lineage, a.EntryDigest)
	})
	options := []kv.FSMOption{verify, kv.WithRouteHistory(nil, native.Identity.Group), kv.WithAuthenticatedMVCCActivationReplay(recovery.AuthorizeReplay)}
	if configure != nil {
		options = append(options, kv.WithRaftBootstrapIdentity(native.Identity.Cluster, native.Identity.Group))
	}
	fsm := kv.NewKvFSMWithHLC(backend, kv.NewHLC(), options...)
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	cfg.NativeIdentity, cfg.NativeAdmission = &native, fixtureNativeAdmission{}
	cfg.directoryOwnership, cfg.mvccWALJournal, cfg.GroupID = owner, recovery.journal, native.Identity.Group
	if configure != nil {
		cfg = configure(cfg, fsm, st, fixture)
	}
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, engine.Close()) }()
	body, err := os.ReadFile(filepath.Join(dir, "fsm.db", "ELASTICKV-MVCC-PROTECTED-MIGRATION"))
	require.NoError(t, err)
	require.True(t, json.Valid(body))
	value, err := st.GetAt(ctx, []byte("key"), 10)
	require.NoError(t, err)
	require.Equal(t, "before-protected-migration", string(value))
	if use != nil {
		use(engine, st)
	}
}
