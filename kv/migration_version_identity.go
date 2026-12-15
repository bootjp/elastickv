package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var migrationVersionIdentityKey = []byte("migration-version-identity")

const migrationIdentityLegacyVersion byte = 1
const migrationIdentityRetirementVersion byte = 2
const migrationIdentityAdoptionVersion byte = 3

var errMigrationRetirementActivationBusy = errors.New("migration retirement activation overlaps a membership reservation")

// EncodeMigrationVersionIdentityActivation returns the Raft frame that makes
// future migration imports, promotions and cleanup preserve CAS version identity.
func EncodeMigrationVersionIdentityActivation() []byte {
	return []byte(raftengine.MigrationVersionIdentityFrame)
}

// IsMigrationVersionIdentityActivation recognizes the replicated marker frame.
func IsMigrationVersionIdentityActivation(data []byte) bool {
	return bytes.HasPrefix(data, []byte("\x06MVI"))
}

// MigrationVersionIdentityEnabled reports whether the store has applied the
// replicated migration version identity marker.
func MigrationVersionIdentityEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	version, err := migrationVersionIdentityVersion(ctx, st)
	return version != 0, err
}

func MigrationVersionRetirementEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	version, err := migrationVersionIdentityVersion(ctx, st)
	return version >= migrationIdentityRetirementVersion, err
}

func MigrationVersionAdoptionEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	version, err := migrationVersionIdentityVersion(ctx, st)
	return version >= migrationIdentityAdoptionVersion, err
}

func migrationVersionIdentityVersion(ctx context.Context, st store.MVCCStore) (byte, error) {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return 0, nil
	}
	return readMigrationVersionIdentity(ctx, metadata)
}

func readMigrationVersionIdentity(ctx context.Context, metadata BootstrapMetadataReader) (byte, error) {
	value, err := metadata.ReadRaftControlMetadata(ctx, migrationVersionIdentityKey)
	if errors.Is(err, store.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(value) > 1 && value[0] == store.RouteScopedVersion {
		if _, err := store.DecodeRouteActivationRecord(value); err != nil {
			return 0, errors.WithStack(err)
		}
		return store.RouteScopedVersion, nil
	}
	if len(value) != 1 || value[0] < migrationIdentityLegacyVersion || value[0] > migrationIdentityAdoptionVersion {
		return 0, errors.New("invalid migration version identity marker")
	}
	return value[0], nil
}

func (f *kvFSM) applyMigrationVersionIdentityActivation(ctx context.Context, data []byte) any {
	var version byte
	switch {
	case bytes.Equal(data, []byte(raftengine.LegacyMigrationVersionIdentityFrame)):
		version = migrationIdentityLegacyVersion
	case bytes.Equal(data, []byte(raftengine.RetirementMigrationVersionIdentityFrame)):
		version = migrationIdentityRetirementVersion
	case bytes.Equal(data, []byte(raftengine.MigrationVersionIdentityFrame)):
		version = migrationIdentityAdoptionVersion
	case bytes.HasPrefix(data, []byte(raftengine.RouteScopedMigrationFrame)):
		return f.applyRouteScopedMigrationActivation(ctx, data)
	default:
		return haltErr(errors.Mark(errors.New("invalid migration version identity frame"), ErrRaftEntryApply))
	}
	err := f.persistMigrationVersionIdentity(ctx, version)
	if errors.Is(err, errMigrationRetirementActivationBusy) {
		return errors.Wrap(ErrVersionCASUnavailable, err.Error())
	}
	if err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "kv/fsm: activate migration version identity"))
	}
	return nil
}

func (f *kvFSM) persistMigrationVersionIdentity(ctx context.Context, version byte) error {
	if !f.versionRetirementConfigured {
		if err := f.configureVersionRetirement(); err != nil {
			return err
		}
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return errors.WithStack(store.ErrRaftControlScopeRequired)
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	var verdict error
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		replayed, err := store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
		if err != nil || replayed {
			return errors.WithStack(err)
		}
		err = f.stageMigrationVersionIdentity(ctx, metadata, version)
		if errors.Is(err, errMigrationRetirementActivationBusy) {
			verdict = err
			return nil
		}
		return err
	})
	return errors.WithStack(errors.Join(err, verdict))
}

func (f *kvFSM) stageMigrationVersionIdentity(ctx context.Context, metadata store.RaftControlMetadataStore, version byte) error {
	current, err := migrationVersionIdentityVersion(ctx, f.store)
	if err != nil || current >= version {
		return err
	}
	if version >= migrationIdentityRetirementVersion {
		if err := f.stageRetirementReaderFloor(ctx, metadata, version); err != nil {
			return err
		}
	}
	if version >= migrationIdentityAdoptionVersion {
		retirement, ok := f.store.(store.VersionRetirementStore)
		if !ok {
			return errors.WithStack(store.ErrVersionRetirementUnavailable)
		}
		if err := retirement.StageVersionAdoptionActivation(ctx); err != nil {
			return errors.WithStack(err)
		}
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, []byte{version}))
}

func (f *kvFSM) stageRetirementReaderFloor(ctx context.Context, metadata store.RaftControlMetadataStore, version byte) error {
	// Embedded, unprotected FSMs do not advertise production capability. Native
	// protected groups persist the reader floor with activation so old binaries
	// reject recovery even if the activating log frame was snapshotted away.
	if f.raftBootstrapIdentity.Cluster == (raftbootstrap.UUID{}) {
		return nil
	}
	policy, err := readAppliedBootstrapPolicy(ctx, metadata, f.raftBootstrapIdentity, f.pendingApplyIdx)
	if err != nil {
		return err
	}
	floor := migrationPolicyReaderFloor(version)
	if policy.Version >= floor {
		return nil
	}
	if policy.Reservation != nil {
		return errors.WithStack(errMigrationRetirementActivationBusy)
	}
	policy.Version = floor
	data, err := raftbootstrap.MarshalPolicyRecord(policy)
	if err != nil {
		return errors.WithStack(err)
	}
	key, err := BootstrapPolicyMetadataKey(policy.Identity)
	if err != nil {
		return err
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, key, data))
}

// Called with a decoded migration identity, or zero for an absent marker.
func migrationPolicyReaderFloor(version byte) uint32 {
	switch version {
	case store.RouteScopedVersion:
		return raftbootstrap.PolicyRouteVersion
	case migrationIdentityAdoptionVersion:
		return raftbootstrap.PolicyAdoptionVersion
	case migrationIdentityRetirementVersion:
		return raftbootstrap.PolicyRetirementVersion
	default:
		return raftbootstrap.PolicyVersion
	}
}
