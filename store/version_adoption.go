package store

import (
	"context"
	"encoding/binary"

	"github.com/cockroachdb/errors"
)

const versionAdoptionMetadataKey = "version-adoption/v1"
const versionAdoptionSchema byte = 1
const InitialVersionAdoptionEpoch uint64 = 1

// ReadVersionAdoptionEpoch returns zero only when the row is absent at this cut.
func ReadVersionAdoptionEpoch(ctx context.Context, rows RaftControlMetadataReader) (uint64, error) {
	raw, err := rows.ReadRaftControlMetadata(ctx, []byte(versionAdoptionMetadataKey))
	if errors.Is(err, ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.Wrap(err, "read version adoption epoch")
	}
	if len(raw) == 0 {
		return 0, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return decodeVersionAdoptionEpoch(raw)
}

func (s *pebbleStore) VersionAdoptionReady(ctx context.Context) error {
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	if s.versionRetirementFor(ctx).adoptionEpoch == 0 {
		return errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return nil
}

func (s *mvccStore) VersionAdoptionReady(ctx context.Context) error {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.VersionAdoptionReady(ctx)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if s.versionRetirement.adoptionEpoch == 0 {
		return errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return nil
}

func snapshotVersionAdoptionEpoch(formatVersion uint32, control map[string][]byte) (uint64, error) {
	epoch, err := decodeVersionAdoptionEpoch(control[versionAdoptionMetadataKey])
	if err != nil {
		return 0, err
	}
	if (formatVersion >= mvccSnapshotVersionV9) != (epoch != 0) {
		return 0, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return epoch, nil
}

func encodeVersionAdoptionEpoch(epoch uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{versionAdoptionSchema}, epoch)
}

func decodeVersionAdoptionEpoch(data []byte) (uint64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	if len(data) != 1+timestampSize || data[0] != versionAdoptionSchema {
		return 0, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	epoch := binary.BigEndian.Uint64(data[1:])
	if epoch == 0 {
		return 0, errors.WithStack(ErrVersionRetirementConflict)
	}
	return epoch, nil
}

func nextVersionAdoptionEpoch(epoch uint64) (uint64, error) {
	if epoch == 0 || epoch == ^uint64(0) {
		return 0, errors.WithStack(ErrValueTooLarge)
	}
	return epoch + 1, nil
}

func prepareVersionRetirementEpoch(state versionRetirementState, record VersionRetirement) (versionRetirementState, VersionRetirement, error) {
	for _, existing := range state.records {
		if existing.record.ID == record.ID {
			if record.Epoch == 0 {
				record.Epoch = existing.record.Epoch
			}
			return state, record, nil
		}
	}
	if record.Epoch != 0 {
		return state, record, errors.WithStack(ErrVersionRetirementConflict)
	}
	if state.adoptionEpoch != 0 {
		epoch, err := nextVersionAdoptionEpoch(state.adoptionEpoch)
		if err != nil {
			return state, record, err
		}
		state.adoptionEpoch, record.Epoch = epoch, epoch
	}
	return state, record, nil
}

func stageVersionAdoptionEpoch(ctx context.Context, metadata RaftControlMetadataStore, epoch uint64) error {
	if epoch == 0 {
		return nil
	}
	ctx = context.WithValue(ctx, versionRetirementStageKey{}, true)
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, []byte(versionAdoptionMetadataKey), encodeVersionAdoptionEpoch(epoch)))
}

func (s *pebbleStore) StageVersionAdoptionActivation(ctx context.Context) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if err := s.lockOpenDB(); err != nil {
		return scope.fail(err)
	}
	state := s.versionRetirementFor(ctx)
	s.dbMu.RUnlock()
	if state.adoptionEpoch != 0 {
		return nil
	}
	state.adoptionEpoch = InitialVersionAdoptionEpoch
	if err := stageVersionAdoptionEpoch(ctx, s, state.adoptionEpoch); err != nil {
		return err
	}
	scope.versionRetirement = &state
	return nil
}

func (s *mvccStore) StageVersionAdoptionActivation(ctx context.Context) error {
	scope := s.memoryEntryScope(ctx)
	if scope == nil || scope.index == 0 || scope.controlOnly {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.staged.versionRetirement.adoptionEpoch != 0 {
		return nil
	}
	if err := stageVersionAdoptionEpoch(ctx, s, InitialVersionAdoptionEpoch); err != nil {
		return err
	}
	scope.staged.versionRetirement.adoptionEpoch = InitialVersionAdoptionEpoch
	return nil
}

func validateVersionRetirementEpochs(state versionRetirementState, epoch uint64) (versionRetirementState, error) {
	for _, record := range state.records {
		if record.record.Epoch > epoch {
			return versionRetirementState{}, errors.WithStack(ErrVersionRetirementConflict)
		}
	}
	state.adoptionEpoch = epoch
	return state, nil
}
