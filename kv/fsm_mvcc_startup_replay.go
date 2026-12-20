package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type mvccStartupReplay struct {
	*store.MVCCStartupReplay
	activation raftengine.AppliedEntryIdentity
	liveStore  store.MVCCStore
	liveClock  *HLC
	livePins   *ActiveTimestampTracker
	observers  []ApplyObserver
	shadow     *kvFSM
}

func (f *kvFSM) BeginMVCCStartupReplay(activation raftengine.AppliedEntryIdentity) (func() error, error) {
	backend, ok := f.store.(interface {
		BeginMVCCStartupReplay() (*store.MVCCStartupReplay, error)
	})
	if !ok || f.mvccStartupVerifier == nil || f.migrationCaptureShadow != nil {
		return nil, errors.New("FSM cannot isolate authenticated pre-activation recovery")
	}
	replay, err := backend.BeginMVCCStartupReplay()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	r := &mvccStartupReplay{
		MVCCStartupReplay: replay, activation: activation,
		liveStore: f.store, liveClock: f.hlc, livePins: f.readTracker, observers: f.applyObservers,
	}
	f.mvccStartupReplay = r
	f.store, f.applyObservers = replay.Legacy(), nil
	if f.hlc != nil {
		f.hlc = NewHLC()
		observeStoreLastCommitTS(f.hlc, f.store)
	}
	if f.readTracker != nil {
		f.readTracker = NewActiveTimestampTracker()
	}
	return func() error { return f.closeMVCCStartupReplay(r) }, nil
}

func (f *kvFSM) applyMVCCStartupReplay(data []byte) any {
	r := f.mvccStartupReplay
	if len(data) != 0 && data[0] >= fsmwire.OpEncryptionMin && data[0] <= fsmwire.OpEncryptionMax &&
		!raftengine.IsFixedCASDataFrame(data) && !raftengine.IsGenerationOnePhaseFrame(data) &&
		!raftengine.IsRouteScopedMigrationActivationFrame(data) && !raftengine.IsMigrationDrainPublicationFrame(data) {
		return haltErr(errors.New("MVCC startup replay requires a recovered encryption checkpoint before replaying writes"))
	}
	entry := f.pendingApplyIdentity
	if err := f.applyMVCCStartupReference(data); err != nil {
		return haltErr(err)
	}

	response := f.apply(data)
	if entry != r.activation {
		return response
	}
	return f.convertMVCCStartupReplay(entry, response)
}

func (f *kvFSM) applyMVCCStartupReference(data []byte) error {
	shadow := f.mvccStartupReplay.shadow
	if shadow == nil {
		return nil
	}
	shadow.pendingApplyIdx = f.pendingApplyIdx
	shadow.pendingApplyIdentity = f.pendingApplyIdentity
	shadow.pendingNativeConfiguration = f.pendingNativeConfiguration
	if response, ok := shadow.Apply(data).(interface{ HaltApply() error }); ok {
		return errors.WithStack(response.HaltApply())
	}
	return nil
}

func (f *kvFSM) convertMVCCStartupReplay(entry raftengine.AppliedEntryIdentity, response any) any {
	r := f.mvccStartupReplay
	activation, ok := response.(store.MVCCActivation)
	if !ok || activation.Index != entry.Index || activation.Term != entry.Term || activation.EntryDigest != entry.Digest {
		return haltErr(errors.Newf("authenticated MVCC activation failed during startup replay: %v", response))
	}
	next, err := r.Convert(context.Background(), activation)
	if err != nil {
		return haltErr(err)
	}
	if r.NeedsLegacyComparison() {
		r.shadow = f.mvccStartupReferenceFSM()
	}
	f.store = next
	return response
}

func (f *kvFSM) mvccStartupReferenceFSM() *kvFSM {
	var clock *HLC
	if f.hlc != nil {
		clock = NewHLC()
		clock.last.Store(f.hlc.last.Load())
		clock.SetPhysicalCeiling(f.hlc.PhysicalCeiling())
	}
	var tracker *ActiveTimestampTracker
	if f.readTracker != nil {
		tracker = NewActiveTimestampTracker()
		copyMVCCStartupPins(tracker, f.readTracker, f.shardGroupID)
	}
	reference := newKVFSMWithHLC(f.store, clock, WithActiveTimestampTracker(tracker), WithRouteHistory(f.routes, f.shardGroupID),
		WithMVCCActivationAuthorizer(f.mvccActivationAuthorizer), WithMVCCLearnerCompletionAuthorizer(f.mvccLearnerAuthorizer),
		WithRouteActivationAuthorizer(f.routeActivationAuthorizer),
		WithGenerationLookup(f.generationLookup),
		WithRaftBootstrapIdentity(f.raftBootstrapIdentity.Cluster, f.raftBootstrapIdentity.Group))
	reference.migrationCodec = f.migrationCodec
	reference.migrationConfigurationIndex.Store(f.migrationConfigurationIndex.Load())
	reference.migrationNamespaceVersion.Store(f.migrationNamespaceVersion.Load())
	reference.migrationNamespaceMembers = f.migrationNamespaceMembers
	reference.ttlInlineCapabilityDisabled = f.ttlInlineCapabilityDisabled
	reference.timestampBindingEnabled.Store(f.timestampBindingEnabled.Load())
	reference.twoGroupPrepareEnabled.Store(f.twoGroupPrepareEnabled.Load())
	reference.prepareEvidenceEnabled.Store(f.prepareEvidenceEnabled.Load())
	reference.commitTSFenceEnabled.Store(f.commitTSFenceEnabled.Load())
	reference.prepareCreationSealed.Store(f.prepareCreationSealed.Load())
	reference.prepareEvidenceReleaseFloor.Store(f.prepareEvidenceReleaseFloor.Load())
	reference.prepareEvidenceTimestampFloor.Store(f.prepareEvidenceTimestampFloor.Load())
	return reference
}

func copyMVCCStartupPins(dst, src *ActiveTimestampTracker, group uint64) {
	if dst == nil || src == nil {
		return
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	dst.ClearBackupPinsForGroup(group)
	for key, pin := range src.backupPins {
		if key.groupID == group {
			_ = dst.ApplyPinWithDeadlineForGroup(key.id, group, pin.readTS, pin.deadline)
		}
	}
}

func (f *kvFSM) publishMVCCStartupReplay(ctx context.Context, cut store.MVCCStartupCut) error {
	r := f.mvccStartupReplay
	if err := r.Publish(ctx, cut); err != nil {
		return errors.WithStack(err)
	}
	if f.hlc != nil {
		r.liveClock.Observe(f.hlc.last.Load())
		r.liveClock.SetPhysicalCeiling(f.hlc.PhysicalCeiling())
	}
	copyMVCCStartupPins(r.livePins, f.readTracker, f.shardGroupID)
	r.livePins.observeReplicatedBackupTimestampFloor(f.backupTimestampFloor.Load())
	f.restoreMVCCStartupResources(r)
	return errors.WithStack(r.Close())
}

func (f *kvFSM) closeMVCCStartupReplay(r *mvccStartupReplay) error {
	if f.mvccStartupReplay == r {
		f.restoreMVCCStartupResources(r)
	}
	return errors.WithStack(r.Close())
}

func (f *kvFSM) restoreMVCCStartupResources(r *mvccStartupReplay) {
	f.readTracker.Close()
	if r.shadow != nil {
		r.shadow.readTracker.Close()
	}
	f.store, f.hlc, f.readTracker, f.applyObservers = r.liveStore, r.liveClock, r.livePins, r.observers
	f.mvccStartupReplay = nil
}

func (f *kvFSM) MVCCStartupReplayActive() bool { return f.mvccStartupReplay != nil }

// CanReuseAuthenticatedInlineBase verifies the migrated FSM's activation
// before the owner recovers the header of its older inline snapshot.
func (f *kvFSM) CanReuseAuthenticatedInlineBase(entry raftengine.AppliedEntryIdentity, commit uint64) (bool, error) {
	if f.mvccStartupVerifier == nil || !requiresMVCCStartupVerification(f.store) {
		return false, nil
	}
	have, present, err := f.LastAppliedIndex()
	if err != nil || !present || have < entry.Index || have > commit {
		return false, errors.Join(errors.New("migrated FSM cannot reuse its authenticated inline base"), err)
	}
	activation, err := f.MVCCLearnerActivation(context.Background())
	if err != nil || activation != entry {
		return false, errors.Join(errors.New("migrated FSM activation differs from the inline snapshot's authenticated WAL"), err)
	}
	return true, nil
}

// CheckRaftMVCCStartupReplay validates the independent publication record
// against the authenticated WAL before snapshot selection can modify the FSM.
func (f *kvFSM) CheckRaftMVCCStartupReplay(ctx context.Context, group uint64, lineage [16]byte,
	activation raftengine.AppliedEntryIdentity, commit uint64, wal [32]byte,
) error {
	backend, ok := f.store.(interface {
		CheckMVCCStartupReplay(context.Context, store.MVCCStartupCut) error
	})
	if !ok {
		return nil
	}
	return errors.WithStack(backend.CheckMVCCStartupReplay(ctx, store.MVCCStartupCut{
		Activation: store.MVCCActivation{Group: group, Lineage: lineage, Index: activation.Index,
			Term: activation.Term, EntryDigest: activation.Digest},
		Commit: commit, WALDigest: wal,
	}))
}

func (f *kvFSM) CommitRaftMVCCStartupReplay() error {
	backend, ok := f.store.(interface{ CommitMVCCStartupReplay() error })
	if !ok {
		return nil
	}
	return errors.WithStack(backend.CommitMVCCStartupReplay())
}
