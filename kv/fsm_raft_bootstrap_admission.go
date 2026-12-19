package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) ApplyChangesAdmission(payload []byte) (bool, error) {
	if raftengine.IsMigrationDrainPublicationFrame(payload) {
		_, err := DecodeMigrationDrainPublication(payload)
		return false, err
	}
	if bytes.HasPrefix(payload, []byte(raftengine.RouteScopedMigrationFrame)) {
		return routeActivationChangesAdmission(context.Background(), f.store, payload)
	}
	return BootstrapApplyChangesAdmission(context.Background(), f.store, f.NativeGroupIdentity(), payload)
}

// BootstrapApplyChangesAdmission revokes for fully decoded encryption mutations
// before sidecar, registry or installed-wrapper effects. It distinguishes a NEW
// activation from a
// deterministic already-active rejection. Repeated activation must not revoke
// healthy sessions when it cannot change P. Call only on the serial apply loop.
func BootstrapApplyChangesAdmission(ctx context.Context, st store.MVCCStore, identity raftbootstrap.Identity, payload []byte) (bool, error) {
	if changed, err := EncryptionApplyChangesAdmission(payload); changed || err != nil {
		return changed, err
	}
	if changed, matched, err := bootstrapActivationChangesAdmission(ctx, st, identity, payload); matched || err != nil {
		return changed, err
	}
	if !raftbootstrap.IsReservedControlPayload(payload) {
		return false, nil
	}
	command, matched, err := ParseGuardedBootstrapCommand(payload)
	if err != nil {
		return false, err
	}
	return matched && command.Kind == raftbootstrap.ControlReserve, nil
}

func bootstrapActivationChangesAdmission(ctx context.Context, st store.MVCCStore, identity raftbootstrap.Identity, payload []byte) (bool, bool, error) {
	_, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !matched {
		return false, matched, errors.WithStack(err)
	}
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return false, true, errors.WithStack(ErrGuardedBootstrapApply)
	}
	key, err := BootstrapPolicyMetadataKey(identity)
	if err != nil {
		return false, true, err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, store.ErrKeyNotFound) {
		return true, true, nil
	}
	if err != nil {
		return false, true, errors.WithStack(err)
	}
	policy, err := raftbootstrap.ParsePolicyRecord(raw)
	if err != nil {
		return false, true, errors.WithStack(err)
	}
	if policy.Identity != identity {
		return false, true, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return false, true, nil
}

func routeActivationChangesAdmission(ctx context.Context, st store.MVCCStore, payload []byte) (bool, error) {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return false, errors.WithStack(ErrGuardedBootstrapApply)
	}
	record, err := store.ReadRouteActivationRecord(ctx, metadata)
	if errors.Is(err, store.ErrKeyNotFound) {
		return routeActivationMayChangeAdmission(ctx, st, payload)
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	digest := raftengine.NewAppliedEntryIdentity(record.Entry.Index, record.Entry.Term, 0, payload).Digest
	if digest != record.Entry.EntryDigest {
		// Apply authenticates a different signed attempt and records its
		// rejection without reopening admission or changing the policy.
		_, err := DecodeRouteScopedMigrationActivation(payload)
		return false, err
	}
	return false, nil
}

func routeActivationMayChangeAdmission(ctx context.Context, st store.MVCCStore, payload []byte) (bool, error) {
	drains, ok := st.(migrationDrainPublicationStore)
	if !ok {
		return true, nil
	}
	cmd, err := DecodeRouteScopedMigrationActivation(payload)
	if err != nil {
		return false, err
	}
	stale, err := routeActivationDrainStale(ctx, drains, cmd)
	return !stale, err
}
