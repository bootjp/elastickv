package clusterbootstrap

import (
	"context"
	"io"
	"slices"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const DedicatedTSOControlStoreName = etcd.DedicatedTSOControlStoreName

func (spec *GroupBootstrapSpec) validateReceivedTSOControl(ctx context.Context, peers []etcd.Peer, id etcd.WALIdentity, cut etcd.SnapshotCut, applied uint64, rows, retained kv.BootstrapMetadataReader) error {
	if err := kv.ValidateReceivedTSOControlAtTerm(ctx, id.Identity, cut.Index, cut.Term, applied, rows, retained); err != nil {
		return errors.WithStack(err)
	}
	return spec.validateTSOIntentFloor(ctx, peers, id, rows)
}

// The activation worker can advance the persisted intent after startup.
func (spec *GroupBootstrapSpec) validateTSOIntentFloor(ctx context.Context, peers []etcd.Peer, id etcd.WALIdentity, rows kv.BootstrapMetadataReader) error {
	intent, present, err := spec.Files.LoadIntent()
	if err != nil || !present || intent.Identity != id.Identity {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return spec.validateReceivedTSOPolicy(ctx, peers, rows, id, intent.Floor)
}

func (spec *GroupBootstrapSpec) validateReceivedTSOPolicy(ctx context.Context, peers []etcd.Peer, rows kv.BootstrapMetadataReader, id etcd.WALIdentity, floor raftbootstrap.Floor) error {
	key, err := kv.BootstrapPolicyMetadataKey(id.Identity)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := rows.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, store.ErrKeyNotFound) && floor.ActivationIndex == 0 {
		return nil
	}
	if err != nil {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	policy, err := raftbootstrap.ParsePolicyRecord(raw)
	if err != nil || (floor.ActivationIndex != 0 && policy.ActivationIndex != floor.ActivationIndex) || policy.Generation < floor.Generation {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return spec.validateSelectedTSOConfiguration(id, policy, peers)
}

func (spec *GroupBootstrapSpec) validateSelectedTSOConfiguration(id etcd.WALIdentity, policy raftbootstrap.PolicyRecord, peers []etcd.Peer) error {
	if err := validateSnapshotConfiguration(policy.Configuration, peers); err != nil {
		return err
	}
	if err := validateTSOWALBaseline(policy, id); err != nil {
		return err
	}
	return validateProvisionedConfiguration(spec, id, policy.Configuration)
}

func validateTSOWALBaseline(policy raftbootstrap.PolicyRecord, id etcd.WALIdentity) error {
	if policy.BaselineDigest != id.BaselineDigest {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

// Proposed shared startup seam: recovery needs an identity/boundary-bound policy
// loader, not an MVCC data store. The existing shared startup remains unchanged;
// this helper uses its real Pebble control backing and adds TSO checks around it.
type tsoBootstrapRecoveryLoader func(context.Context, raftbootstrap.Identity, uint64) (raftbootstrap.PolicyRecord, error)

// BuildProtectedDedicatedTSOGroup requires explicitly migrated durable state.
// A prepared group may reach native v2 verification, not active-policy readiness.
// It neither initializes a missing DB nor imports legacy snapshots.
// publicMethods belongs to the parent listener; options may carry its at-rest
// encryption wiring. The ShardGroup never exposes this backing as a data store.
func BuildProtectedDedicatedTSOGroup(
	raftID string, group noderuntime.GroupSpec, baseDir string, multi, bootstrap, joinAsLearner bool,
	bootstrapServers, bootstrapSeed []raftengine.Server, factory raftengine.Factory,
	clock *kv.HLC, proposalObserver kv.ProposalObserver,
	spec *GroupBootstrapSpec, domain *BootstrapDomain, publicMethods []string,
	open *GroupOpen, options ...store.PebbleStoreOption,
) (*GroupRuntime, *kv.ShardGroup, error) {
	dir := noderuntime.GroupDataDir(baseDir, raftID, group.ID, multi)
	native, err := validateProtectedTSOFactory(raftID, group, dir, factory, spec, domain)
	if err != nil {
		return nil, nil, err
	}
	if open == nil {
		open, err = PrepareGroupOpen(raftengine.FactoryConfig{DataDir: dir, GroupID: group.ID, LocalID: raftID, LocalAddress: group.Address, Bootstrap: bootstrap, JoinAsLearner: joinAsLearner, Peers: bootstrapServers, BootstrapSeed: bootstrapSeed}, spec, "")
		if err != nil {
			return nil, nil, errors.Wrap(err, "protected TSO requires an explicitly migrated control store and existing native WAL")
		}
		defer open.Close()
		if err := open.LockStore(dir, group.ID); err != nil {
			return nil, nil, errors.Wrap(err, "protected TSO requires an explicitly migrated control store")
		}
	}
	st, err := open.Store.Open(options...)
	if err != nil {
		return nil, nil, errors.Wrap(err, "open protected TSO control store")
	}
	if err := open.ValidatePendingActivation(st, spec.snapshotCipher()); err != nil {
		return nil, nil, errors.Join(err, st.Close())
	}
	sm, err := openProtectedTSOFSM(open, st, clock, spec)
	if err != nil {
		return nil, nil, errors.Join(err, st.Close())
	}
	if domain.Encryption != nil {
		sm.checkpointCipher = domain.Encryption.wiring.Cipher
	}
	setup := NewProtectedTSOStartup(spec, st, sm, domain, publicMethods)
	native = native.WithNamespaceRecovery(open.Native, protectedTSONamespaceVerifier(dir, spec, sm, options, open.Native))
	protected := &protectedGroupFactory{Factory: native.WithBootstrapStartup(setup), spec: spec}
	inner, err := noderuntime.BuildRuntimeForGroup(raftID, group, baseDir, multi, bootstrap,
		bootstrapServers, bootstrapSeed, st, sm, protected, joinAsLearner, open.Native)
	if err != nil {
		return nil, nil, errors.Join(err, st.Close())
	}
	runtime := &GroupRuntime{GroupRuntime: inner}
	runtime.BootstrapDomain = domain
	runtime.BootstrapPeerConfig = spec.Config
	sg := &kv.ShardGroup{Engine: runtime.Engine, TSOState: sm.TSOStateMachine}
	sg.Txn = kv.NewLeaderProxyForShardGroup(sg, kv.WithProposalObserver(proposalObserver))
	return runtime, sg, nil
}

func openProtectedTSOFSM(open *GroupOpen, st store.MVCCStore, clock *kv.HLC, spec *GroupBootstrapSpec) (*protectedTSOStateMachine, error) {
	if !open.Native.Pending() {
		sm, err := NewProtectedTSOStateMachine(st, clock, spec.Intent.Identity)
		if err != nil {
			return nil, err
		}
		sm.SetSnapshotInspectionDirectory(spec.Dir)
		sm.SetSnapshotInspectionCipher(spec.snapshotCipher())
		return sm, nil
	}
	sm := &protectedTSOStateMachine{backing: st, identity: spec.Intent.Identity, recoveryClock: clock, groupDir: spec.Dir, checkpointCipher: spec.snapshotCipher()}
	if err := open.Native.RestorePendingFSM(sm); err != nil {
		return nil, errors.WithStack(err)
	}
	return sm, nil
}

func validateProtectedTSOFactory(raftID string, group noderuntime.GroupSpec, dir string, factory raftengine.Factory, spec *GroupBootstrapSpec, domain *BootstrapDomain) (*etcd.Factory, error) {
	if !validProtectedTSOWiring(group, dir, spec, domain) {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	native, ok := factory.(*etcd.Factory)
	if !ok || native == nil {
		return nil, errors.New("protected TSO requires the native etcd factory")
	}
	if _, err := validateBootstrapStartup(spec.Config, spec.Intent, raftengine.FactoryConfig{GroupID: group.ID, LocalID: raftID, LocalAddress: group.Address}); err != nil {
		return nil, errors.WithStack(err)
	}
	preflight := &protectedGroupFactory{spec: spec}
	if err := preflight.PreflightRaftDataDir(dir, noderuntime.RaftEngineEtcd); err != nil {
		return nil, err
	}
	return native, nil
}

func validProtectedTSOWiring(group noderuntime.GroupSpec, dir string, spec *GroupBootstrapSpec, domain *BootstrapDomain) bool {
	return group.ID == noderuntime.DedicatedTSORaftGroupID && spec != nil && spec.Config != nil && spec.Files != nil && spec.Dir == dir && domain != nil && domain.Admission != nil
}

type protectedTSOStateMachine struct {
	*kv.GuardedTSOStateMachine
	backing            store.MVCCStore
	groupDir           string
	checkpointCipher   *encryption.Cipher
	preparation        raftbootstrap.Digest
	validateCheckpoint checkpointValidator
	recoveryClock      *kv.HLC
	identity           raftbootstrap.Identity
	verifiedSnapshot   uint64
}

// RestoreAt installs the indexed control image on this FSM's own backing.
// During pending recovery the predecessor rows cannot initialize the guard.
// Construct it from the installed image before native can accept this pointer.
func (f *protectedTSOStateMachine) RestoreAt(index uint64, r io.Reader) error {
	if f.GuardedTSOStateMachine != nil {
		return errors.WithStack(f.GuardedTSOStateMachine.RestoreAt(index, r))
	}
	backing, ok := f.backing.(kv.TSODurableBacking)
	if !ok {
		return errors.WithStack(kv.ErrTSODurableBacking)
	}
	state, err := kv.NewDurableTSOStateMachine(nil, backing)
	if err != nil {
		return errors.WithStack(err)
	}
	guard, err := kv.NewGuardedTSOStateMachine(state, f.identity, nil)
	if err != nil {
		return errors.WithStack(err)
	}
	guard.SetSnapshotInspectionDirectory(f.groupDir)
	guard.SetSnapshotInspectionCipher(f.checkpointCipher)
	if err := guard.RestoreAt(index, r); err != nil {
		return errors.WithStack(err)
	}
	sm, err := NewProtectedTSOStateMachine(f.backing, f.recoveryClock, f.identity)
	if err != nil {
		return err
	}
	sm.validateCheckpoint = f.validateCheckpoint
	sm.checkpointCipher = f.checkpointCipher
	sm.BindPreparation(f.preparation, f.groupDir)
	*f = *sm
	return nil
}

// Protected scalar effects are part of the indexed full control image. They
// must not be reapplied without entry identity by native's legacy HLC warmup.
func (f *protectedTSOStateMachine) IsVolatileOnlyPayload([]byte) bool { return false }

// DurableSnapshotMarker bounds installation without enabling replay skips.
func (f *protectedTSOStateMachine) DurableSnapshotMarker() (uint64, bool, error) {
	reader, ok := f.backing.(raftengine.AppliedIndexReader)
	if !ok {
		return 0, false, errors.WithStack(kv.ErrTSODurableBacking)
	}
	index, present, err := reader.LastAppliedIndex()
	return index, present, errors.WithStack(err)
}

func (f *protectedTSOStateMachine) ApplyChangesAdmission(payload []byte) (bool, error) {
	changed, err := kv.BootstrapApplyChangesAdmission(context.Background(), f.backing, f.identity, payload)
	return changed, errors.WithStack(err)
}

func NewProtectedTSOStateMachine(st store.MVCCStore, clock *kv.HLC, identity raftbootstrap.Identity) (*protectedTSOStateMachine, error) {
	backing, ok := st.(kv.TSODurableBacking)
	if !ok {
		return nil, errors.WithStack(kv.ErrTSODurableBacking)
	}
	sm, err := kv.NewDurableTSOStateMachine(clock, backing)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	guarded, err := kv.NewGuardedTSOStateMachine(sm, identity, nil)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	f := &protectedTSOStateMachine{GuardedTSOStateMachine: guarded, backing: st, identity: identity}
	index, err := tsoBackingAppliedIndex(st)
	if err != nil {
		return nil, err
	}
	if err := f.validateStoredTSORecovery(index); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *protectedTSOStateMachine) validateStoredTSORecovery(index uint64) error {
	_, err := f.PolicyLoader()(context.Background(), f.identity, index)
	if !errors.Is(err, store.ErrKeyNotFound) {
		return err
	}
	// This permits Open to verify the native v2 WAL binding. It grants no
	// admission and does not reinterpret malformed or inconsistent P as absent.
	_, err = f.preparedTSOConfiguration(index)
	return err
}

func (f *protectedTSOStateMachine) preparedTSOConfiguration(applied uint64) (kv.PreparedBootstrapActivation, error) {
	var zero kv.PreparedBootstrapActivation
	if err := f.requireTSOScalarSnapshot(); err != nil {
		return zero, err
	}
	metadata, ok := f.backing.(store.RaftControlMetadataStore)
	if !ok {
		return zero, errors.WithStack(kv.ErrTSODurableBacking)
	}
	prepared, err := kv.ReadPreparedBootstrapActivation(context.Background(), metadata, f.identity)
	if err != nil {
		return zero, errors.WithStack(err)
	}
	if err := f.ValidatePreparedScalars(prepared.Probe.BaselineContext, applied, f.AppliedConfigurationIndex()); err != nil {
		return zero, errors.Join(kv.ErrBootstrapActivationPreparation, err)
	}
	return prepared, nil
}

func (f *protectedTSOStateMachine) requireTSOScalarSnapshot() error {
	snapshot, err := f.Snapshot()
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(snapshot.Close())
}

// NewPreparedTSOStateMachine is the explicit initial-activation constructor.
// The caller has already migrated the selected scalar snapshot and prepared
// the signed baseline while offline. No P or runtime readiness is fabricated.
// Production passes nil proof: the engine injects its pre-apply native image
// even on cold replay. A test/startup getter may supply an independent ordered
// projection, never a closure waiting on runtime.engine. The normal recovery
// factory never calls this.
func NewPreparedTSOStateMachine(st store.MVCCStore, clock *kv.HLC, identity raftbootstrap.Identity, proof func(context.Context) (kv.BootstrapActivationNativeProof, error)) (*protectedTSOStateMachine, error) {
	backing, ok := st.(kv.TSODurableBacking)
	if !ok {
		return nil, errors.WithStack(kv.ErrBootstrapActivationNativeProof)
	}
	key, err := kv.BootstrapPolicyMetadataKey(identity)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if _, err := backing.ReadRaftControlMetadata(context.Background(), key); !errors.Is(err, store.ErrKeyNotFound) {
		return nil, errors.Join(kv.ErrBootstrapActivationPreparation, err)
	}
	state, err := kv.NewDurableTSOStateMachine(clock, backing)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := validatePreparedTSOCut(st, backing, state, identity); err != nil {
		return nil, err
	}
	guarded, err := kv.NewGuardedTSOStateMachine(state, identity, proof)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &protectedTSOStateMachine{GuardedTSOStateMachine: guarded, backing: st, identity: identity}, nil
}

func validatePreparedTSOCut(st store.MVCCStore, backing kv.TSODurableBacking, state *kv.TSOStateMachine, identity raftbootstrap.Identity) error {
	prepared, err := kv.ReadPreparedBootstrapActivation(context.Background(), backing, identity)
	if err != nil {
		return errors.WithStack(err)
	}
	index, err := tsoBackingAppliedIndex(st)
	if err != nil {
		return err
	}
	if index != prepared.Probe.CommitIndex {
		return errors.WithStack(kv.ErrBootstrapActivationPreparation)
	}
	if err := state.ValidatePreparedScalars(prepared.Probe.BaselineContext, index, state.AppliedConfigurationIndex()); err != nil {
		return errors.Join(kv.ErrBootstrapActivationPreparation, err)
	}
	return nil
}

func tsoBackingAppliedIndex(st store.MVCCStore) (uint64, error) {
	reader, ok := st.(raftengine.AppliedIndexReader)
	if !ok {
		return 0, errors.WithStack(kv.ErrTSODurableBacking)
	}
	index, known, err := reader.LastAppliedIndex()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if !known || index == 0 {
		return 0, errors.WithStack(kv.ErrTSODurableBacking)
	}
	return index, nil
}

func (f *protectedTSOStateMachine) PolicyLoader() tsoBootstrapRecoveryLoader {
	return func(ctx context.Context, identity raftbootstrap.Identity, applied uint64) (raftbootstrap.PolicyRecord, error) {
		var zero raftbootstrap.PolicyRecord
		if identity != f.identity {
			return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		// Constructor permits an empty backing for explicit migration; recovery
		// must additionally require its scalar row, not just a standalone P row.
		if err := f.requireTSOScalarSnapshot(); err != nil {
			return zero, err
		}
		policy, err := kv.LoadAppliedBootstrapPolicy(ctx, f.backing, identity, applied)
		if err != nil {
			return zero, errors.WithStack(err)
		}
		if policy.LastConfigurationIndex != f.AppliedConfigurationIndex() {
			return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		return policy, nil
	}
}

func NewProtectedTSOStartup(spec *GroupBootstrapSpec, st store.MVCCStore, sm *protectedTSOStateMachine, domain *BootstrapDomain, publicMethods []string) bootstrapStartupFactory {
	base := newBootstrapStartupForGroup(spec.Config, spec.Files, spec.Intent, st, publicMethods, domain)
	return func(cfg raftengine.FactoryConfig, transport *etcd.GRPCTransport) (*etcd.BootstrapStartup, error) {
		if sm == nil || (cfg.StateMachine != nil && cfg.StateMachine != sm) {
			return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		cfg.StateMachine = sm
		startup, err := base(cfg, transport)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		validate := startup.ValidateRecovered
		startup.ValidateRecovered = func(state etcd.RecoveredState) error {
			if err := validateProtectedTSORecoveryWithArtifact(sm, *startup.NativeIdentity, state, spec.Dir, spec.Config.Activation); err != nil {
				return err
			}
			return validate(state)
		}
		recovered := startup.RecoveredAdmission
		startup.RecoveredAdmission = func(state etcd.RecoveredState) error {
			if err := validateProtectedTSORecoveryWithArtifact(sm, *startup.NativeIdentity, state, spec.Dir, spec.Config.Activation); err != nil {
				domain.Admission.LatchFatal(err)
				startup.Close()
				return err
			}
			return errors.WithStack(recovered(state))
		}
		return startup, nil
	}
}

func ValidateProtectedTSORecovery(sm *protectedTSOStateMachine, expected etcd.WALIdentity, state etcd.RecoveredState) error {
	return validateProtectedTSORecoveryWithArtifact(sm, expected, state, "", nil)
}

func validateProtectedTSORecoveryWithArtifact(sm *protectedTSOStateMachine, expected etcd.WALIdentity, state etcd.RecoveredState, dir string, activation []byte) error {
	actual, verified := state.Identity()
	if !verified || actual != expected {
		return errors.WithStack(etcd.ErrWALIdentity)
	}
	policy, err := sm.PolicyLoader()(context.Background(), expected.Identity, state.AppliedIndex())
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return validatePreparedTSORecovery(sm, expected, state, dir, activation)
		}
		return err
	}
	if err := validateTSOWALBaseline(policy, expected); err != nil {
		return err
	}
	return validateBootstrapRecoveredConfiguration(policy, state)
}

func validatePreparedTSORecovery(sm *protectedTSOStateMachine, expected etcd.WALIdentity, state etcd.RecoveredState, dir string, activation []byte) error {
	prepared, err := sm.preparedTSOConfiguration(state.AppliedIndex())
	if err != nil {
		return err
	}
	if err := state.VerifyPreparation(prepared.ManifestDigest); err != nil {
		return errors.WithStack(err)
	}
	meta, ok := sm.backing.(kv.BootstrapMetadataReader)
	if !ok {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := kv.ValidateUnactivatedCheckpoint(context.Background(), meta, prepared, state.AppliedIndex()); err != nil {
		return errors.WithStack(err)
	}
	if err := validateStoredPreparation(dir, meta, prepared, expected, activation); err != nil {
		return err
	}
	// Only C is compared here. No synthetic P is stored or published; the
	// parent's callback still verifies marker/floor zero and publishes Identity.
	configuration := raftbootstrap.PolicyRecord{Configuration: prepared.Probe.Configuration, LastConfigurationIndex: sm.AppliedConfigurationIndex()}
	return validateBootstrapRecoveredConfiguration(configuration, state)
}

// These hooks verify an already-atomic configuration recipe. They deliberately
// cannot synthesize a new P/config proof after RawNode has changed membership.
func (f *protectedTSOStateMachine) RecordAppliedNamespaceConfiguration(index uint64, members []uint64) error {
	if index != f.AppliedConfigurationIndex() {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	applied, err := tsoBackingAppliedIndex(f.backing)
	if err != nil {
		return err
	}
	return f.validateConfigurationMembers(applied, members)
}

func (f *protectedTSOStateMachine) RecoverNamespaceConfiguration(snapshotIndex uint64, members []uint64) error {
	if f.verifiedSnapshot != 0 && snapshotIndex == f.verifiedSnapshot {
		f.verifiedSnapshot = 0
		index, err := tsoBackingAppliedIndex(f.backing)
		if err != nil {
			return err
		}
		return f.validateConfigurationMembers(index, members)
	}
	if f.AppliedConfigurationIndex() == 0 || f.AppliedConfigurationIndex() > snapshotIndex {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return f.validateConfigurationMembers(snapshotIndex, members)
}

func (f *protectedTSOStateMachine) validateConfigurationMembers(boundary uint64, members []uint64) error {
	index, err := tsoBackingAppliedIndex(f.backing)
	if err != nil {
		return err
	}
	if index != boundary {
		return errors.Wrapf(raftbootstrap.ErrInconsistent, "TSO control image applied index %d differs from selected index %d", index, boundary)
	}
	policy, err := f.PolicyLoader()(context.Background(), f.identity, index)
	if err != nil {
		if !errors.Is(err, store.ErrKeyNotFound) {
			return err
		}
		prepared, err := f.preparedTSOConfiguration(index)
		if err != nil {
			return err
		}
		return matchTSOConfigurationMembers(prepared.Probe.Configuration, members)
	}
	return matchTSOConfigurationMembers(policy.Configuration, members)
}

func matchTSOConfigurationMembers(configuration raftbootstrap.Configuration, members []uint64) error {
	want := make([]uint64, 0, len(configuration.Members))
	for _, member := range configuration.Members {
		want = append(want, member.ID)
	}
	got := slices.Clone(members)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

var _ raftengine.NamespaceConfigurationAware = (*protectedTSOStateMachine)(nil)
var _ raftengine.SnapshotMarkerReader = (*protectedTSOStateMachine)(nil)
var _ raftengine.ApplyNativeConfigurationAware = (*protectedTSOStateMachine)(nil)
var _ raftengine.ApplyAdmissionChangeAware = (*protectedTSOStateMachine)(nil)

func (f *protectedTSOStateMachine) BindPreparation(pin raftbootstrap.Digest, dir string) {
	f.preparation, f.groupDir = pin, dir
	f.SetSnapshotInspectionDirectory(dir)
	f.SetSnapshotInspectionCipher(f.checkpointCipher)
}

func (f *protectedTSOStateMachine) BindCheckpointPolicyValidator(validate checkpointValidator) {
	f.validateCheckpoint = validate
}

func (f *protectedTSOStateMachine) validateTSOCheckpoint(index uint64) error {
	if f.preparation == (raftbootstrap.Digest{}) {
		return nil
	}
	ctx := context.Background()
	policy, err := kv.LoadAppliedBootstrapPolicy(ctx, f.backing, f.identity, index)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil // The enclosing checkpoint verifies the unactivated cut.
	}
	if err != nil {
		return errors.WithStack(err)
	}
	rows, ok := f.backing.(kv.BootstrapMetadataReader)
	if !ok || f.validateCheckpoint == nil {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	prepared, err := kv.ReadPreparedBootstrapActivation(ctx, rows, f.identity)
	if err != nil {
		return errors.WithStack(err)
	}
	return f.validateCheckpoint(rows, prepared, policy, index)
}

func (f *protectedTSOStateMachine) CaptureOwnerSnapshotAt(index uint64) (raftengine.Snapshot, error) {
	snap, err := kv.CaptureBootstrapCheckpoint(f.groupDir, f.backing, f.identity, index, f.preparation, f.checkpointCipher, func() (raftengine.Snapshot, error) {
		// The native owner serializes capture with apply. Guarded capture
		// advances the scalar and backing marker across committed no-ops.
		snapshot, err := f.GuardedTSOStateMachine.CaptureOwnerSnapshotAt(index)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if err := f.validateTSOCheckpoint(index); err != nil {
			return nil, errors.Join(err, snapshot.Close())
		}
		return snapshot, nil
	})
	return snap, errors.WithStack(err)
}
