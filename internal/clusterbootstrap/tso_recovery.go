package clusterbootstrap

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

func protectedTSONamespaceVerifier(dir string, spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, options []store.PebbleStoreOption, open *etcd.ReceivedSnapshotOpen) etcd.NamespaceRecoveryVerifier {
	return func(ctx context.Context, source etcd.NamespaceRecoverySource) (uint64, bool, error) {
		reader := bufio.NewReader(source.Snapshot())
		magic, err := reader.Peek(len("EKVTSO06"))
		if err != nil {
			return 0, false, errors.WithStack(err)
		}
		var index uint64
		if string(magic) == "EKVTSO06" {
			index, err = tsoBackingAppliedIndex(sm.backing)
			if err == nil && index <= source.SnapshotIndex() {
				return 0, false, nil // Indexed restore can compare directly with the retained state.
			}
			if err == nil {
				err = reconstructNativeTSOTail(ctx, spec, sm, source, reader, index, options, open.SnapshotMembers())
			}
		} else {
			index, err = verifyLegacyTSONamespace(ctx, dir, spec, sm, source, reader)
		}
		if err != nil {
			return 0, false, err
		}
		sm.verifiedSnapshot = source.SnapshotIndex()
		return index, true, nil
	}
}

// Reconstruct through the retained applied boundary. Native replay owns
// subsequent committed entries, including their ordinary admission callbacks.
func reconstructNativeTSOTail(ctx context.Context, spec *GroupBootstrapSpec, live *protectedTSOStateMachine, source etcd.NamespaceRecoverySource, snapshot io.Reader, retained uint64, options []store.PebbleStoreOption, members []uint64) error {
	if retained > source.CommitIndex() {
		return errors.WithStack(kv.ErrTSODurableBacking)
	}
	return errors.WithStack(kv.WithPrivateTSOReplay(spec.Dir, options, func(st store.MVCCStore) error {
		private := &protectedTSOStateMachine{backing: st, identity: live.identity, checkpointCipher: live.checkpointCipher, groupDir: spec.Dir, recoveryClock: kv.NewHLC()}
		if err := private.RestoreAt(source.SnapshotIndex(), snapshot); err != nil {
			return err
		}
		if err := replayNativeTSOTail(ctx, spec, private, source, retained); err != nil {
			return err
		}
		if err := private.validateConfigurationMembers(retained, members); err != nil {
			return err
		}
		return installReplayedTSO(live, private, retained)
	}))
}

// The ordinary staged restore compares all live barriers before its recoverable
// swap. Stream directly from the private backing into the staging store.
func installReplayedTSO(live, private *protectedTSOStateMachine, index uint64) (err error) {
	snap, err := private.Snapshot()
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, snap.Close()) }()
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := snap.WriteTo(w)
		done <- errors.Join(err, w.CloseWithError(err))
	}()
	err = live.RestoreAt(index, r)
	return errors.Join(err, r.CloseWithError(err), <-done)
}

func replayNativeTSOTail(ctx context.Context, spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, source etcd.NamespaceRecoverySource, retained uint64) error {
	for _, entry := range source.Replay() {
		if entry.Index > retained {
			break
		}
		native, err := prepareNativeTSOEntry(ctx, spec, sm, source, &entry)
		if err != nil {
			return err
		}
		if err := replayTSOControlEntry(ctx, sm, native, entry); err != nil {
			return err
		}
	}
	return nil
}

func prepareNativeTSOEntry(ctx context.Context, spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, source etcd.NamespaceRecoverySource, entry *etcd.OfflineBaselineReplayEntry) (raftengine.NativeConfiguration, error) {
	var native raftengine.NativeConfiguration
	if len(entry.Payload) == 0 || entry.Type != kv.TSOBaselineNormalEntry {
		return native, nil
	}
	payload, err := spec.activationPlaintext(entry.Index, entry.Payload)
	if err != nil {
		return native, err
	}
	entry.Payload = payload
	command, activation, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !activation || command.Proof != nil {
		return native, errors.WithStack(err)
	}
	// Already-active commands replay their deterministic receipt without a
	// first-activation proof, just as they do on the native apply path.
	changes, err := sm.ApplyChangesAdmission(payload)
	if err != nil || !changes {
		return native, err
	}
	return snapshotTSOActivationConfiguration(ctx, spec.Dir, sm, source, command.Manifest)
}

func snapshotTSOActivationConfiguration(ctx context.Context, dir string, sm *protectedTSOStateMachine, source etcd.NamespaceRecoverySource, manifest raftbootstrap.BaselineManifest) (raftengine.NativeConfiguration, error) {
	var native raftengine.NativeConfiguration
	rows, ok := sm.backing.(kv.BootstrapMetadataReader)
	if !ok {
		return native, errors.WithStack(kv.ErrTSODurableBacking)
	}
	prepared, err := kv.ReadPreparedBootstrapActivation(ctx, rows, sm.identity)
	if err != nil {
		return native, errors.WithStack(err)
	}
	if err := validatePreparedManifest(prepared, source.Identity(), manifest); err != nil {
		return native, err
	}
	// The scalar configuration index came from the restored checkpoint. Bind
	// it to the signed preparation and the roles in the selected descriptor.
	// Any intervening configuration entry stops private replay.
	index := sm.AppliedConfigurationIndex()
	if index != prepared.Probe.Configuration.Index || index > source.SnapshotIndex() {
		return native, errors.WithStack(kv.ErrBootstrapActivationNativeProof)
	}
	conf, err := selectedTSOConfState(dir, source)
	if err != nil {
		return native, err
	}
	return tsoRecoveryConfiguration(source.Identity(), prepared, conf, index)
}

// Native holds the group root lock and has verified the selected descriptor
// before entering the namespace verifier. Its term and index name that file.
func selectedTSOConfState(dir string, source etcd.NamespaceRecoverySource) (*raftpb.ConfState, error) {
	path := filepath.Join(dir, "snap", fmt.Sprintf("%016x-%016x.snap", source.SnapshotTerm(), source.SnapshotIndex()))
	checkpoint, err := snap.Read(zap.NewNop(), path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	meta := checkpoint.GetMetadata()
	if meta.GetIndex() != source.SnapshotIndex() || meta.GetTerm() != source.SnapshotTerm() || meta.GetConfState() == nil {
		return nil, errors.WithStack(kv.ErrBootstrapActivationNativeProof)
	}
	return meta.GetConfState(), nil
}

type tsoNamespaceRecipe struct {
	manifest raftbootstrap.BaselineManifest
	prepared kv.PreparedBootstrapActivation
	native   raftengine.NativeConfiguration
	index    uint64
}

func loadTSORecoveryManifest(payload []byte) (raftbootstrap.BaselineManifest, error) {
	command, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !matched {
		return raftbootstrap.BaselineManifest{}, errors.Join(kv.ErrTSODurableBacking, err)
	}
	return command.Manifest, nil
}

func loadTSORecoveryRecipe(spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, source etcd.NamespaceRecoverySource) (tsoNamespaceRecipe, error) {
	var recipe tsoNamespaceRecipe
	manifest, err := tsoManifestForSelectedWAL(spec, sm, source.Identity())
	if err != nil {
		return recipe, err
	}
	prepared, err := BootstrapLocalPreparation(spec.Config.Local.Member, manifest)
	if err != nil {
		return recipe, err
	}
	identity := source.Identity()
	if err := ValidatePreparedBootstrapIdentity(prepared, identity); err != nil {
		return recipe, err
	}
	index, err := tsoBackingAppliedIndex(sm.backing)
	if err != nil {
		return recipe, err
	}
	if !validTSORecoveryBoundary(index, manifest.CommitIndex, source) {
		return recipe, errors.WithStack(kv.ErrTSODurableBacking)
	}
	native, err := loadTSORecoveryNative(source, prepared)
	if err != nil {
		return recipe, err
	}
	return tsoNamespaceRecipe{manifest: manifest, prepared: prepared, native: native, index: index}, nil
}

func tsoManifestForSelectedWAL(spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, id etcd.WALIdentity) (raftbootstrap.BaselineManifest, error) {
	if len(spec.Config.Activation) != 0 {
		if err := validateBootstrapActivationRequest(spec.Config.Activation, id); err != nil {
			return raftbootstrap.BaselineManifest{}, err
		}
		return loadTSORecoveryManifest(spec.Config.Activation)
	}
	metadata, ok := sm.backing.(kv.BootstrapMetadataReader)
	if !ok {
		return raftbootstrap.BaselineManifest{}, errors.WithStack(kv.ErrTSODurableBacking)
	}
	p, err := kv.ReadPreparedBootstrapActivation(context.Background(), metadata, id.Identity)
	if err != nil {
		return raftbootstrap.BaselineManifest{}, errors.WithStack(err)
	}
	if p.Manifest != nil {
		return *p.Manifest, validatePreparedManifest(p, id, *p.Manifest)
	}
	m, err := kv.ReadActivationManifest(context.Background(), metadata, id.Identity)
	if errors.Is(err, store.ErrKeyNotFound) {
		m = raftbootstrap.BaselineManifest{BaselineContext: p.Probe.BaselineContext, Members: []raftbootstrap.BaselineMemberEvidence{p.Probe.Evidence}}
	} else if err != nil {
		return m, errors.WithStack(err)
	}
	return m, validatePreparedManifest(p, id, m)
}

func validTSORecoveryBoundary(index, baseline uint64, source etcd.NamespaceRecoverySource) bool {
	return index >= baseline && index <= source.CommitIndex() && source.SnapshotIndex() <= baseline
}

func loadTSORecoveryNative(source etcd.NamespaceRecoverySource, prepared kv.PreparedBootstrapActivation) (raftengine.NativeConfiguration, error) {
	configuration, configurationIndex, err := source.Configuration()
	if err != nil {
		return raftengine.NativeConfiguration{}, errors.WithStack(err)
	}
	return tsoRecoveryConfiguration(source.Identity(), prepared, configuration, configurationIndex)
}

func tsoRecoveryConfiguration(id etcd.WALIdentity, prepared kv.PreparedBootstrapActivation, configuration *raftpb.ConfState, configurationIndex uint64) (raftengine.NativeConfiguration, error) {
	native := raftengine.NativeConfiguration{Index: configurationIndex, Voters: configuration.GetVoters(),
		VotersOutgoing: configuration.GetVotersOutgoing(), Learners: configuration.GetLearners(), LearnersNext: configuration.GetLearnersNext(), AutoLeave: configuration.GetAutoLeave()}
	for _, member := range prepared.Probe.Configuration.Members {
		native.Members = append(native.Members, raftengine.NativeConfigurationMember{ID: member.ID, Address: member.Address})
	}
	if _, err := kv.BootstrapActivationProofFromNative(id.Identity, native, prepared); err != nil {
		return native, errors.WithStack(err)
	}
	return native, nil
}

func verifyLegacyTSONamespace(ctx context.Context, dir string, spec *GroupBootstrapSpec, sm *protectedTSOStateMachine, source etcd.NamespaceRecoverySource, snapshot io.Reader) (uint64, error) {
	recipe, err := loadTSORecoveryRecipe(spec, sm, source)
	if err != nil {
		return 0, err
	}
	baseline, err := reconstructSelectedTSOBaseline(ctx, snapshot, source, recipe.manifest)
	if err != nil {
		return 0, err
	}
	plan := &bootstrapOfflineTSOPlan{prepared: recipe.prepared}
	plan.probe, err = raftbootstrap.MarshalBaselineProbe(recipe.prepared.Probe)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	err = plan.withBackup(ctx, etcd.BaselinePreparationContext{DataDir: dir,
		BackupDir: etcd.OfflineBaselineBackupDirectory(dir, recipe.manifest), Manifest: recipe.manifest}, func(original kv.TSOBaselineState, _ etcd.BaselineStoreProof) error {
		if original.DataDigest != baseline.DataDigest {
			return errors.WithStack(kv.ErrTSOBaseline)
		}
		return CompareReplayedTSOControl(ctx, sm, recipe.prepared, baseline, recipe.native, source.Replay(), recipe.index)
	})
	return recipe.index, err
}

func reconstructSelectedTSOBaseline(ctx context.Context, snapshot io.Reader, source etcd.NamespaceRecoverySource, manifest raftbootstrap.BaselineManifest) (kv.TSOBaselineState, error) {
	var entries []kv.TSOBaselineEntry
	for _, entry := range source.Replay() {
		if entry.Index <= manifest.CommitIndex {
			entries = append(entries, kv.TSOBaselineEntry{Index: entry.Index, Term: entry.Term, Type: entry.Type, Payload: entry.Payload})
		}
	}
	state, err := kv.ReconstructTSOBaseline(ctx, snapshot, kv.TSOBaselineCut{
		SnapshotIndex: source.SnapshotIndex(), SnapshotTerm: source.SnapshotTerm(), CommitIndex: manifest.CommitIndex,
		CommitTerm: manifest.CommitTerm, LastLogIndex: manifest.CommitIndex, ConfigurationIndex: manifest.Configuration.Index}, func(yield func(kv.TSOBaselineEntry) error) error {
		for _, entry := range entries {
			if err := yield(entry); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && (state.DataDigest != manifest.DataDigest || state.Watermark != manifest.Watermark) {
		err = kv.ErrTSOBaseline
	}
	return state, errors.WithStack(err)
}

func CompareReplayedTSOControl(ctx context.Context, actual *protectedTSOStateMachine, prepared kv.PreparedBootstrapActivation, baseline kv.TSOBaselineState, native raftengine.NativeConfiguration, entries []etcd.OfflineBaselineReplayEntry, index uint64) (err error) {
	dir, err := os.MkdirTemp("", "tso-recovery-expected-")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.RemoveAll(dir)
	if _, err := InitializePreparedTSOBaseline(ctx, dir, baseline, prepared); err != nil {
		return err
	}
	st, err := store.NewPebbleStore(filepath.Join(dir, DedicatedTSOControlStoreName))
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, st.Close()) }()
	sm, err := NewProtectedTSOStateMachine(st, nil, prepared.Probe.Identity)
	if err != nil {
		return err
	}
	if err := replayTSOControlSuffix(ctx, sm, native, entries, baseline.AppliedIndex, index); err != nil {
		return err
	}
	return compareTSOControlImages(ctx, st, actual.backing, index)
}

func replayTSOControlSuffix(ctx context.Context, sm *protectedTSOStateMachine, native raftengine.NativeConfiguration, entries []etcd.OfflineBaselineReplayEntry, baseline, index uint64) error {
	for _, entry := range entries {
		if entry.Index <= baseline || entry.Index > index {
			continue
		}
		if err := replayTSOControlEntry(ctx, sm, native, entry); err != nil {
			return err
		}
	}
	return nil
}

func compareTSOControlImages(ctx context.Context, expectedStore, actualStore store.MVCCStore, index uint64) error {
	expected, err := store.ProbeBootstrapBaseline(ctx, expectedStore)
	if err != nil {
		return errors.WithStack(err)
	}
	observed, err := store.ProbeBootstrapBaseline(ctx, actualStore)
	if err != nil {
		return errors.WithStack(err)
	}
	if expected.AppliedIndex != index || expected.DataDigest != observed.DataDigest {
		return errors.WithStack(kv.ErrTSODurableBacking)
	}
	return nil
}

func replayTSOControlEntry(ctx context.Context, sm *protectedTSOStateMachine, native raftengine.NativeConfiguration, entry etcd.OfflineBaselineReplayEntry) error {
	if entry.Type != kv.TSOBaselineNormalEntry {
		return errors.Wrap(kv.ErrTSODurableBacking, "configuration changes after legacy baseline require a complete control snapshot")
	}
	if len(entry.Payload) == 0 {
		return errors.WithStack(sm.SetDurableAppliedIndex(entry.Index))
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	sm.SetApplyNativeConfiguration(native)
	sm.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(entry.Index, entry.Term, entry.Type, entry.Payload))
	result := sm.Apply(entry.Payload)
	sm.ClearApplyEntryIdentity()
	if halt, ok := result.(interface{ HaltApply() error }); ok {
		if err := halt.HaltApply(); err != nil {
			return errors.WithStack(err)
		}
	}
	if response, ok := result.(error); ok {
		// Native apply can return a deterministic client error after committing
		// the entry. Require the same durable advance in the private replay.
		applied, err := tsoBackingAppliedIndex(sm.backing)
		if err != nil || applied != entry.Index {
			return errors.Join(kv.ErrTSODurableBacking, response, err)
		}
	}
	return nil
}
