package kv

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrMigrationActivationCutChanged = errors.New("signed migration activation cut changed")

// MigrationDrainPublication uses the existing activation approvals. Their
// attempt digest binds the complete inventory, including its Raft index.
type MigrationDrainPublication struct {
	Inventory  store.MigrationDrainInventory
	Activation RouteScopedMigrationActivation
}

func MarshalMigrationDrainPublication(p MigrationDrainPublication) ([]byte, error) {
	if err := p.Inventory.VerifyTerminal(); err != nil {
		return nil, errors.WithStack(err)
	}
	attempt, err := p.Inventory.ActivationAttempt()
	if err != nil || attempt != p.Activation.Attempt {
		return nil, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	if !p.matchesActivation() {
		return nil, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	body, err := json.Marshal(p)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) > maxMarshaledCommandSize-len(raftengine.MigrationDrainPublicationFrame) {
		return nil, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	return append([]byte(raftengine.MigrationDrainPublicationFrame), body...), nil
}

func (p MigrationDrainPublication) matchesActivation() bool {
	a, i := p.Activation, p.Inventory
	return len(a.Authorization) != 0 && a.Group == i.Group && a.Lineage == i.Lineage && a.DrainFence == i.FenceDigest &&
		i.Index > a.LogicalActivation.Index && a.validLogicalActivation() && stableMigrationConfiguration(a.Configuration) &&
		a.Manifest == RouteScopedMigrationManifest()
}

func DecodeMigrationDrainPublication(frame []byte) (MigrationDrainPublication, error) {
	var p MigrationDrainPublication
	if !raftengine.IsMigrationDrainPublicationFrame(frame) || len(frame) > maxMarshaledCommandSize {
		return p, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if err := json.Unmarshal(frame[len(raftengine.MigrationDrainPublicationFrame):], &p); err != nil {
		return p, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	canonical, err := MarshalMigrationDrainPublication(p)
	if err != nil || !bytes.Equal(frame, canonical) {
		return p, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return p, nil
}

type migrationDrainPublicationStore interface {
	routeActivationStore
	store.MigrationDrainInventoryStore
	store.RaftEntryApplier
}

func (f *kvFSM) applyMigrationDrainPublication(ctx context.Context, data []byte) any {
	p, err := DecodeMigrationDrainPublication(data)
	if err != nil {
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	st, ok := f.store.(migrationDrainPublicationStore)
	if !ok || !f.matchesRouteActivationEntryIdentity(p.Activation, data) {
		return haltErr(errors.Mark(ErrMVCCActivationUnauthorized, ErrRaftEntryApply))
	}
	var rejected bool
	err = st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		var err error
		rejected, err = f.stageMigrationDrainPublication(tx, st, p)
		return err
	})
	if err != nil {
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	if rejected {
		return errors.WithStack(ErrMigrationActivationCutChanged)
	}
	return nil
}

func (f *kvFSM) stageMigrationDrainPublication(ctx context.Context, st migrationDrainPublicationStore, p MigrationDrainPublication) (bool, error) {
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known {
		return false, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	a := p.Activation
	if f.routeActivationAuthorizer == nil {
		return false, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if err := f.routeActivationAuthorizer(a, a.Configuration, a.Attempt, a.LogicalActivation); err != nil {
		return false, err
	}
	if f.pendingApplyIdx <= applied {
		return f.replayMigrationDrainPublication(ctx, st, p)
	}
	return f.applyFreshMigrationDrainPublication(ctx, st, p)
}

func (f *kvFSM) applyFreshMigrationDrainPublication(ctx context.Context, st migrationDrainPublicationStore, p MigrationDrainPublication) (bool, error) {
	activeAlready, err := migrationDrainActivationCommitted(ctx, st)
	if err != nil {
		return false, err
	}
	stale, err := migrationDrainPublicationStale(ctx, st, p.Inventory)
	if err != nil {
		return false, err
	}
	if activeAlready || stale || p.Inventory.Index != f.pendingApplyIdx || !MVCCActivationConfigurationMatches(p.Activation.Configuration, *f.pendingNativeConfiguration) {
		_, err := store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
		return true, errors.WithStack(err)
	}
	return false, f.persistMigrationDrainPublication(ctx, st, p)
}

func (f *kvFSM) replayMigrationDrainPublication(ctx context.Context, st migrationDrainPublicationStore, p MigrationDrainPublication) (bool, error) {
	if p.Inventory.Index != f.pendingApplyIdx || !MVCCActivationConfigurationMatches(p.Activation.Configuration, *f.pendingNativeConfiguration) {
		return true, nil
	}
	current, err := st.ReadMigrationDrainInventory(ctx)
	if err != nil {
		return false, errors.WithStack(err)
	}
	// The authenticated WAL supplies the historical entry identity once a
	// later attestation has replaced the inventory at this index. Always
	// verify the approval before replay and compare the record if retained.
	if current.Index > f.pendingApplyIdx {
		return false, nil
	}
	if current.Index < f.pendingApplyIdx {
		return replayRejectedDrainPublication(ctx, st, current, p.Inventory)
	}
	attempt, err := current.ActivationAttempt()
	if err != nil || attempt != p.Activation.Attempt {
		return false, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return false, nil
}

func migrationDrainPublicationStale(ctx context.Context, st store.MigrationDrainInventoryStore, next store.MigrationDrainInventory) (bool, error) {
	current, err := st.ReadMigrationDrainInventory(ctx)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil && next.CatalogIndex < current.CatalogIndex, errors.WithStack(err)
}

func replayRejectedDrainPublication(ctx context.Context, st store.RaftControlMetadataStore, current, proposed store.MigrationDrainInventory) (bool, error) {
	if proposed.CatalogIndex < current.CatalogIndex {
		return true, nil
	}
	active, err := migrationDrainActivationCommitted(ctx, st)
	if err != nil || !active {
		return false, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return true, nil
}

func migrationDrainActivationCommitted(ctx context.Context, st store.RaftControlMetadataStore) (bool, error) {
	_, err := store.ReadRouteActivationRecord(ctx, st)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, errors.WithStack(err)
}

func (f *kvFSM) persistMigrationDrainPublication(ctx context.Context, st migrationDrainPublicationStore, p MigrationDrainPublication) error {
	active, err := MigrationVersionIdentityEnabled(ctx, f.store)
	if err != nil || !active || !f.commitTSFenceEnabled.Load() {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	logical, err := f.routeActivationCut(ctx, st, *f.pendingNativeConfiguration)
	if err != nil || logical != p.Activation.LogicalActivation {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return errors.WithStack(st.StageMigrationDrainInventory(ctx, p.Inventory))
}
