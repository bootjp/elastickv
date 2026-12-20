package kv

import (
	"bytes"
	"context"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var migrationVersionIdentityKey = []byte(store.MigrationVersionIdentityMarkerKey)
var migrationVersionIdentityValue = []byte{1}

// EncodeMigrationVersionIdentityActivation fixes ownership before issuing tokens.
func EncodeMigrationVersionIdentityActivation() []byte {
	return []byte(raftengine.MigrationVersionIdentityFrame)
}

// IsMigrationVersionIdentityActivation recognizes the replicated marker frame.
func IsMigrationVersionIdentityActivation(data []byte) bool {
	return bytes.HasPrefix(data, []byte(raftengine.MigrationVersionIdentityFrame))
}

// MigrationVersionIdentityEnabled reports whether the store has applied the
// replicated migration version identity marker.
func MigrationVersionIdentityEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return false, nil
	}
	value, err := metadata.ReadRaftControlMetadata(ctx, migrationVersionIdentityKey)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if !store.ValidMigrationVersionIdentityMarker(value) {
		return false, errors.New("invalid migration version identity marker")
	}
	return true, nil
}

func (f *kvFSM) applyMigrationVersionIdentityActivation(ctx context.Context, data []byte) any {
	if !bytes.Equal(data, []byte(raftengine.MigrationVersionIdentityFrame)) {
		return haltErr(errors.Mark(errors.New("invalid migration version identity frame"), ErrRaftEntryApply))
	}
	if err := f.checkFixedGroup(ctx); err != nil {
		if errors.Is(err, ErrVersionCASUnavailable) {
			return err
		}
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	err := f.persistMigrationVersionIdentity(ctx)
	if err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "kv/fsm: activate migration version identity"))
	}
	return nil
}

func (f *kvFSM) persistMigrationVersionIdentity(ctx context.Context) error {
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return errors.WithStack(store.ErrRaftControlScopeRequired)
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		replayed, err := store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
		if err != nil || replayed {
			return errors.WithStack(err)
		}
		enabled, err := MigrationVersionIdentityEnabled(ctx, f.store)
		if err != nil || enabled {
			return err
		}
		return errors.WithStack(metadata.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, migrationVersionIdentityValue))
	})
	return errors.WithStack(err)
}

var errCASFixedCatalog = errors.New("version CAS requires fixed ownership")

func (f *kvFSM) rejectMigrationAfterCAS(ctx context.Context) (any, bool) {
	active, err := MigrationVersionIdentityEnabled(ctx, f.store)
	if err != nil {
		return haltErr(errors.Mark(err, ErrRaftEntryApply)), true
	}
	if !active {
		return nil, false
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return casEntryHalt(store.ErrRaftControlScopeRequired), true
	}
	var replay bool
	err = applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		var stageErr error
		replay, stageErr = store.StageRaftEntryProgress(tx, f.pendingApplyIdx)
		return errors.WithStack(stageErr)
	})
	if err != nil {
		return casEntryHalt(err), true
	}
	if replay {
		return nil, true
	}
	return errors.Wrap(store.ErrMigrationOwnership, errCASFixedCatalog.Error()), true
}

func touchesFixedCatalog(req *pb.Request) bool {
	for _, m := range req.GetMutations() {
		key := m.GetKey()
		if distribution.IsCatalogRouteKey(key) || distribution.IsCatalogSplitJobKey(key) || bytes.Equal(key, distribution.CatalogVersionKey()) {
			return true
		}
	}
	return false
}

// Inspect only replicated facts before opening the entry transaction. The
// Raft apply loop serializes this check with split jobs and migration commands.
func (f *kvFSM) checkFixedGroup(ctx context.Context) error {
	id := f.NativeGroupIdentity()
	if !f.commitTSFenceEnabled.Load() || id.Group == 0 || id.Group != f.shardGroupID || id.Cluster == (raftbootstrap.UUID{}) {
		return ErrVersionCASUnavailable
	}
	if err := f.checkCASMembership(ctx, id); err != nil {
		return err
	}
	return checkInitialCASCatalog(ctx, f.store, id.Group)
}

func checkInitialCASCatalog(ctx context.Context, st store.MVCCStore, groupID uint64) error {
	catalog := distribution.NewCatalogStore(st)
	snapshot, err := catalog.SnapshotAt(ctx, math.MaxUint64)
	if err != nil {
		return errors.WithStack(err)
	}
	if snapshot.Version != 1 || len(snapshot.Routes) != 1 {
		return ErrVersionCASUnavailable
	}
	if !initialCASDescriptor(snapshot.Routes[0], groupID) {
		return ErrVersionCASUnavailable
	}
	jobs, err := catalog.ListSplitJobsAt(ctx, math.MaxUint64)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(jobs) != 0 {
		return ErrVersionCASUnavailable
	}
	return checkNoMigrationHistory(ctx, st)
}

func initialCASDescriptor(r distribution.RouteDescriptor, groupID uint64) bool {
	return r.GroupID == groupID && r.State == distribution.RouteStateActive && len(r.Start)+len(r.End) == 0 &&
		r.ParentRouteID == 0 && r.SplitAtHLC == 0 && r.MigrationJobID == 0 && !r.StagedVisibilityActive && r.MinWriteTSExclusive == 0
}

// CheckMutableOwnership is an admission check only. Apply rechecks the marker.
func CheckMutableOwnership(ctx context.Context, st store.MVCCStore) error {
	active, err := MigrationVersionIdentityEnabled(ctx, st)
	if err != nil {
		return err
	}
	if active {
		return errors.WithStack(errCASFixedCatalog)
	}
	return nil
}

func (f *kvFSM) checkCASMembership(ctx context.Context, id raftbootstrap.Identity) error {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok || f.pendingApplyIdx == 0 {
		return ErrVersionCASUnavailable
	}
	policy, err := readAppliedBootstrapPolicy(ctx, metadata, id, f.pendingApplyIdx-1)
	if errors.Is(err, store.ErrKeyNotFound) {
		// Direct FSM fixtures have no membership manager. Production admission
		// requires an active protected runtime before submitting this frame.
		return nil
	}
	if err != nil {
		return err
	}
	if policy.Reservation != nil {
		return ErrVersionCASUnavailable
	}
	return nil
}

func checkNoMigrationHistory(ctx context.Context, st store.MVCCStore) error {
	view, err := readMigrationServingState(ctx, st)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(view.Ownership)+len(view.Readiness)+len(view.Partitions.Partitions)+len(view.Partitions.Receipts) != 0 || view.Partitions.Generation != "" {
		return ErrVersionCASUnavailable
	}
	if reader, ok := st.(store.MVCCHistoryRetainer); ok {
		_, _, held, err := reader.ReadMVCCHistoryHold(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
		if held {
			return ErrVersionCASUnavailable
		}
	}
	present, err := store.HasMigrationRecords(st)
	if err != nil {
		return errors.WithStack(err)
	}
	if present {
		return ErrVersionCASUnavailable
	}
	return nil
}
