package server

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestProtectedMVCCActivationWatcher(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base, configDir, artifacts := t.TempDir(), t.TempDir(), t.TempDir()
	raw, cfg := enablementPeerConfig(t)
	group := noderuntime.GroupSpec{ID: 1, Address: cfg.Local.Address}
	dir := enablementLegacyCut(t, base, group)
	manifest := enablementSignedBaseline(t, dir, cfg, group)
	payload := enablementMigrateAndCertify(t, dir, cfg, manifest)
	raw.ActivationFile = filepath.Join(configDir, "activation.bin")
	require.NoError(t, os.WriteFile(raw.ActivationFile, payload, 0o600))
	writeMVCCActivationTestJSON(t, configDir, "group-1.json", raw)
	enablementStartProtected(t, base, configDir, group).close()

	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	trust := mvccActivationTrust{Group: group.ID, Lineage: cfg.Local.Cluster, Members: map[uint64][]byte{cfg.Local.Member: pub}}
	writeMVCCActivationTestJSON(t, artifacts, "group-1.trust.json", trust)
	baseline, err := raftbootstrap.MarshalBaselineManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifacts, "group-1.baseline"), baseline, 0o600))
	t.Setenv(mvccActivationDirEnv, artifacts)
	t.Setenv(mvccProtectedBaselineDirEnv, artifacts)
	node := enablementStartProtected(t, base, configDir, group)
	runtime := node.runtime
	engine, ok := runtime.Engine.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	require.True(t, ok)
	native, _, authoritative := engine.NativeConfigurationSnapshot()
	require.True(t, authoritative)
	cmd := kv.MVCCActivationCommand{Group: group.ID, Lineage: trust.Lineage, Configuration: native}
	writeMVCCActivationTestJSON(t, artifacts, "group-1.request.json", cmd)
	issued, err := submitMVCCActivation(t.Context(), runtime, runtime.Engine, artifacts, &trust)
	require.ErrorIs(t, err, kv.ErrMVCCActivationUnauthorized)
	require.False(t, issued)
	require.NoError(t, trust.addApproval(&cmd, cfg.Local.Member, key))
	writeMVCCActivationTestJSON(t, artifacts, "group-1.request.json", cmd)
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	issued, err = submitMVCCActivation(ctx, runtime, runtime.Engine, artifacts, &trust)
	require.NoError(t, err)
	require.True(t, issued)
	require.NoError(t, watchMVCCActivation(ctx, runtime, runtime.Engine, artifacts))
	activationStore, ok := runtime.Store.(store.MVCCActivationStore)
	require.True(t, ok)
	a, exists, err := activationStore.ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	require.Greater(t, a.Index, native.Index)
}

func writeMVCCActivationTestJSON(t *testing.T, dir, name string, value any) {
	t.Helper()
	body, err := json.Marshal(value)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), body, 0o600))
}

func TestProtectedMVCCActivationAdmissionScope(t *testing.T) {
	domain, fixture := readyMVCCActivationEncryption(t)
	const group = uint64(1)
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	trust := mvccActivationTrust{Group: group, Lineage: [16]byte{1}, Members: map[uint64][]byte{1: pub}}
	cmd := kv.MVCCActivationCommand{Group: group, Lineage: trust.Lineage,
		Configuration: raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1},
			Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "localhost:9000"}}}}
	require.NoError(t, trust.addApproval(&cmd, 1, key))
	require.NoError(t, trust.authorize(t.Context(), cmd))
	plain, err := kv.MarshalMVCCActivationCommand(cmd)
	require.NoError(t, err)
	ctx, op, err := domain.Admission.BeginMVCCActivation(t.Context(), group, plain)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	_, _, err = domain.Admission.Begin(t.Context(), raftadmission.MVCCActivation)
	require.ErrorIs(t, err, raftadmission.ErrClosed)
	wrap := fixture.group.RaftPayloadWrap()
	final, err := wrap(plain)
	require.NoError(t, err)
	_, err = domain.Admission.BindProposal(ctx, group, plain)
	require.Error(t, err, "encrypted admission must reject cleartext")
	bound, err := domain.Admission.BindProposal(ctx, group, final)
	require.NoError(t, err)
	check := func(request raftengine.NativeRequest) error {
		return domain.Admission.WithNative(ctx, group, func(scope raftengine.NativeScope) error { return scope.Check(bound, request) })
	}
	require.NoError(t, check(raftengine.NativeRequest{Operation: raftengine.NativeProposal, PayloadDigest: sha256.Sum256(final)}))
	require.ErrorIs(t, check(raftengine.NativeRequest{Operation: raftengine.NativeProposal, PayloadDigest: sha256.Sum256(plain)}), raftadmission.ErrClosed)
	require.ErrorIs(t, check(raftengine.NativeRequest{Operation: raftengine.NativeReadIndex}), raftadmission.ErrClosed)
	changed := cmd
	changed.Configuration.Index++
	require.NoError(t, trust.addApproval(&changed, 1, key))
	alternate, err := kv.MarshalMVCCActivationCommand(changed)
	require.NoError(t, err)
	alternate, err = wrap(alternate)
	require.NoError(t, err)
	_, err = domain.Admission.BindProposal(ctx, group, alternate)
	require.ErrorIs(t, err, raftadmission.ErrClosed, "only the authorized plaintext may be sealed")
	_, child, err := domain.Admission.Begin(ctx, raftadmission.Recovery)
	require.ErrorIs(t, err, raftadmission.ErrClosed)
	require.Nil(t, child)
	for _, changed := range []kv.MVCCActivationCommand{
		{Group: group + 1, Lineage: cmd.Lineage, Configuration: cmd.Configuration, Authorization: cmd.Authorization},
		{Group: group, Lineage: [16]byte{2}, Configuration: cmd.Configuration, Authorization: cmd.Authorization},
	} {
		other, err := kv.MarshalMVCCActivationCommand(changed)
		require.NoError(t, err)
		other, err = wrap(other)
		require.NoError(t, err)
		_, err = domain.Admission.BindProposal(ctx, group, other)
		require.ErrorIs(t, err, raftadmission.ErrClosed)
	}
	for _, kind := range []raftadmission.Kind{raftadmission.Control, raftadmission.Recovery, raftadmission.HLC} {
		other, otherOp, err := domain.Admission.Begin(t.Context(), kind)
		require.NoError(t, err)
		_, err = domain.Admission.BindProposal(other, group, final)
		otherOp.CancelAndJoin()
		require.ErrorIs(t, err, clusterbootstrap.ErrBootstrapAdmissionPayload)
	}
}

func readyMVCCActivationEncryption(t *testing.T) (*clusterbootstrap.BootstrapDomain, *encryptionRuntimeIOFixture) {
	t.Helper()
	fixture := newEncryptionRuntimeIOFixture(t)
	request := bootstrapEncryptionDomainRequest(true, false, fixture.cfg.SidecarPath)
	domain, err := clusterbootstrap.NewBootstrapDomain(raftbootstrap.UUID{1}, []noderuntime.GroupSpec{{ID: 1}},
		request, bootstrapEncryptionDomainWiring(fixture))
	require.NoError(t, err)
	t.Cleanup(domain.Admission.Close)
	bootstrapIngressObserve(t, domain.Admission, 1)
	bootstrapTransportRepublish(t, &clusterbootstrap.StartupPublicKVGate{Domain: domain})
	require.NoError(t, domain.AttachEncryptionGroup(1, fixture.group))
	ticket, err := domain.Admission.EncryptionTicket()
	require.NoError(t, err)
	require.NoError(t, domain.Admission.PublishEncryption(ticket, raftbootstrap.Digest{1}))
	return domain, fixture
}

func TestRouteScopedRequestSigning(t *testing.T) {
	conf := raftengine.NativeConfiguration{Index: 7, Voters: []uint64{1}, Learners: []uint64{2},
		Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "a"}, {ID: 2, Address: "b"}}}
	d := store.MigrationDrainInventory{Group: 2, Lineage: [16]byte{1}, Index: 13, CatalogIndex: 1,
		FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{}}
	attempt, err := d.ActivationAttempt()
	require.NoError(t, err)
	r := kv.RouteDrainRequest{Inventory: d, Activation: kv.RouteScopedMigrationActivation{
		Group: d.Group, Lineage: d.Lineage, Configuration: conf, Attempt: attempt, DrainFence: d.FenceDigest,
		LogicalActivation: store.MVCCActivation{Group: d.Group, Lineage: d.Lineage, Index: 6, ConfigurationIndex: 4, Term: 1, EntryDigest: [32]byte{1}}, Manifest: kv.RouteScopedMigrationManifest()}}
	trust := mvccActivationTrust{Group: d.Group, Lineage: d.Lineage, Members: map[uint64][]byte{}}
	pub, voter, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	pub2, learner, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	trust.Members[1], trust.Members[2] = pub, pub2
	for _, manifest := range [][32]byte{store.LegacyRouteScopedMigrationManifest(), store.DataOnlyRouteScopedMigrationManifest()} {
		old := r
		old.Activation.Manifest = manifest
		require.ErrorIs(t, trust.signRoute(&old, 1, voter), kv.ErrMVCCActivationUnauthorized)
		require.ErrorIs(t, trust.signRoute(&old, 2, learner), kv.ErrMVCCActivationUnauthorized)
	}
	require.NoError(t, trust.signRoute(&r, 1, voter))
	require.ErrorIs(t, trust.verifyRouteScopedApprovals(r.Activation, conf, attempt, r.Activation.LogicalActivation), kv.ErrMVCCActivationUnauthorized)
	require.NoError(t, trust.signRoute(&r, 2, learner))
	require.NoError(t, trust.verifyRouteScopedApprovals(r.Activation, conf, attempt, r.Activation.LogicalActivation))
	r.Inventory.CatalogIndex++
	r.Activation.Authorization = nil
	require.ErrorIs(t, trust.signRoute(&r, 1, voter), kv.ErrMVCCActivationUnauthorized)
}

func TestRouteScopedActivationApprovals(t *testing.T) {
	conf := raftengine.NativeConfiguration{Index: 7, Voters: []uint64{1, 2}, Learners: []uint64{3},
		Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "a"}, {ID: 2, Address: "b"}, {ID: 3, Address: "c"}}}
	trust := mvccActivationTrust{Group: 2, Lineage: [16]byte{1}, Members: map[uint64][]byte{}}
	logical := store.MVCCActivation{Group: trust.Group, Lineage: trust.Lineage, Index: 6, Term: 2, ConfigurationIndex: 4, EntryDigest: [32]byte{3}}
	cmd := kv.RouteScopedMigrationActivation{Group: 2, Lineage: trust.Lineage, Configuration: conf, Attempt: [32]byte{9},
		DrainFence: [32]byte{2}, LogicalActivation: logical, Manifest: kv.RouteScopedMigrationManifest()}
	unsigned, err := kv.MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	var approvals []mvccActivationApproval
	for _, member := range conf.Members {
		pub, key, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		trust.Members[member.ID] = pub
		approvals = append(approvals, mvccActivationApproval{Member: member.ID, Signature: ed25519.Sign(key, routeScopedActivationStatement(unsigned, member.ID))})
	}
	cmd.Authorization, err = json.Marshal(approvals)
	require.NoError(t, err)
	frame, err := kv.MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	decoded, err := kv.DecodeRouteScopedMigrationActivation(frame)
	require.NoError(t, err)
	require.NoError(t, trust.verifyRouteScopedApprovals(decoded, conf, cmd.Attempt, logical))
	_, err = kv.DecodeRouteScopedMigrationActivation(append(frame, ' '))
	require.ErrorIs(t, err, kv.ErrMVCCActivationUnauthorized)
	for i := range approvals {
		partial := cmd
		remaining := append([]mvccActivationApproval{}, approvals[:i]...)
		partial.Authorization, err = json.Marshal(append(remaining, approvals[i+1:]...))
		require.NoError(t, err)
		require.ErrorIs(t, trust.verifyRouteScopedApprovals(partial, conf, cmd.Attempt, logical), kv.ErrMVCCActivationUnauthorized)
	}
	for name, mutate := range map[string]func(*kv.RouteScopedMigrationActivation){
		"group":               func(c *kv.RouteScopedMigrationActivation) { c.Group++ },
		"lineage":             func(c *kv.RouteScopedMigrationActivation) { c.Lineage[1]++ },
		"attempt":             func(c *kv.RouteScopedMigrationActivation) { c.Attempt[1]++ },
		"drain fence":         func(c *kv.RouteScopedMigrationActivation) { c.DrainFence[1]++ },
		"missing drain fence": func(c *kv.RouteScopedMigrationActivation) { c.DrainFence = [32]byte{} },
		"manifest":            func(c *kv.RouteScopedMigrationActivation) { c.Manifest[1]++ },
		"configuration":       func(c *kv.RouteScopedMigrationActivation) { c.Configuration.Index++ },
		"joint":               func(c *kv.RouteScopedMigrationActivation) { c.Configuration.VotersOutgoing = []uint64{1} },
	} {
		t.Run(name, func(t *testing.T) {
			changed := cmd
			mutate(&changed)
			require.ErrorIs(t, trust.verifyRouteScopedApprovals(changed, changed.Configuration, changed.Attempt, changed.LogicalActivation), kv.ErrMVCCActivationUnauthorized)
		})
	}
	for name, change := range map[string]func(*store.MVCCActivation){
		"group":         func(a *store.MVCCActivation) { a.Group++ },
		"lineage":       func(a *store.MVCCActivation) { a.Lineage[0]++ },
		"index":         func(a *store.MVCCActivation) { a.Index++ },
		"term":          func(a *store.MVCCActivation) { a.Term++ },
		"configuration": func(a *store.MVCCActivation) { a.ConfigurationIndex++ },
		"digest":        func(a *store.MVCCActivation) { a.EntryDigest[0]++ },
	} {
		t.Run("predecessor/"+name, func(t *testing.T) {
			changed := cmd
			change(&changed.LogicalActivation)
			require.ErrorIs(t, trust.verifyRouteScopedApprovals(cmd, conf, cmd.Attempt, changed.LogicalActivation), kv.ErrMVCCActivationUnauthorized)
			require.ErrorIs(t, trust.verifyRouteScopedApprovals(changed, conf, cmd.Attempt, changed.LogicalActivation), kv.ErrMVCCActivationUnauthorized)
		})
	}
	require.ErrorIs(t, trust.verifyRouteScopedApprovals(cmd, conf, [32]byte{2}, logical), kv.ErrMVCCActivationUnauthorized)
	stale := conf
	stale.Index++
	require.ErrorIs(t, trust.verifyRouteScopedApprovals(cmd, stale, cmd.Attempt, logical), kv.ErrMVCCActivationUnauthorized)
}
