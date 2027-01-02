package store

import (
	"bytes"
	"io"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func stageSnapshotServingMetadata(batch *pebble.Batch, meta streamingMVCCRestoreMetadata) error {
	if err := stageSnapshotOwnership(batch, meta.migrationOwnership); err != nil {
		return err
	}
	if err := pebbleMemComparableKeys.stageSnapshotPartitions(batch, meta.migrationPartitions); err != nil {
		return err
	}
	// Readiness has one raw row per job; publish it in the same batch.
	for _, state := range meta.migrationReadiness {
		if err := batch.Set(pebbleMemComparableKeys.meta(migrationReadyKey(state.JobID)), encodeTargetStagedReadinessState(state), nil); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func readSnapshotPartitions(r io.Reader, version uint32) (MigrationOwnershipPartitionState, error) {
	if version < mvccSnapshotVersionV7 {
		return MigrationOwnershipPartitionState{}, nil
	}
	data, err := readMVCCSnapshotBytes(r, "snapshot ownership partitions")
	if err != nil {
		return MigrationOwnershipPartitionState{}, err
	}
	return decodeMigrationOwnershipPartitions(data)
}

func (s *pebbleStore) readMigrationServingMetadata() ([]TargetStagedReadinessState, migrationServingAdmissionIndex, error) {
	readiness, err := s.loadPebbleTargetReadinessStatesFromDB()
	if err != nil {
		return nil, migrationServingAdmissionIndex{}, err
	}
	if _, err := s.readMigrationRetiredJobs(); err != nil {
		return nil, migrationServingAdmissionIndex{}, err
	}
	ownership, err := s.readMigrationOwnership()
	if err != nil {
		return nil, migrationServingAdmissionIndex{}, err
	}
	partitions, err := s.readMigrationOwnershipPartitions()
	if err != nil {
		return nil, migrationServingAdmissionIndex{}, err
	}
	return readiness, buildMigrationServingAdmission(ownership, partitions), nil
}

func (f pebbleKeyFormat) stageSnapshotPartitions(batch *pebble.Batch, state MigrationOwnershipPartitionState) error {
	encoded, err := encodeMigrationOwnershipPartitions(state)
	if err != nil {
		return err
	}
	return errors.WithStack(batch.Set(f.meta(migrationOwnershipPartitionMetaKey), encoded, nil))
}

func stageSnapshotOwnership(batch *pebble.Batch, states []MigrationOwnershipState) error {
	encoded, err := encodeMigrationOwnership(states)
	if err != nil {
		return err
	}
	return errors.WithStack(batch.Set(pebbleMemComparableKeys.meta(migrationOwnershipMetaKeyBytes), encoded, nil))
}

// A native snapshot may retain valid migration metadata. External restore
// uses the same decoders and separately requires the decoded state to be empty.
func snapshotMigrationMetadataSize(key, value []byte) (int, error) {
	switch {
	case IsMigrationOwnershipPartitionMetadataKey(key):
		state, err := decodeMigrationOwnershipPartitions(value)
		return len(state.Partitions) + len(state.Receipts), err
	case bytes.Equal(key, migrationOwnershipMetaKeyBytes):
		states, err := decodeMigrationOwnership(value)
		return len(states), err
	case bytes.Equal(key, migrationRetiredMetaKeyBytes):
		states, ok := decodeMigrationRetiredJobs(value)
		return snapshotMigrationCollectionSize(len(states), ok)
	case bytes.Equal(key, migrationAckMetaKeyBytes):
		states, ok := decodeMigrationImportAcks(value)
		return snapshotMigrationCollectionSize(len(states), ok)
	case bytes.Equal(key, migrationHLCFloorMetaKeyBytes):
		states, ok := decodeMigrationHLCFloors(value)
		return snapshotMigrationCollectionSize(len(states), ok)
	case bytes.Equal(key, migrationPromoteMetaKeyBytes):
		states, ok := decodeMigrationPromotionStates(value)
		return snapshotMigrationCollectionSize(len(states), ok)
	default:
		_, ok := decodeTargetStagedReadinessState(value)
		return snapshotMigrationCollectionSize(1, ok)
	}
}

func snapshotMigrationCollectionSize(size int, valid bool) (int, error) {
	if !valid {
		return 0, errors.New("corrupt snapshot migration metadata")
	}
	return size, nil
}
