package store

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const migrationMarker = "migration-version-identity"

func (s *pebbleStore) checkMigrationMarkerWrite(ctx context.Context, value []byte) error {
	if len(value) > 1 && value[0] == RouteScopedVersion {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	old, err := s.ReadRaftControlMetadata(ctx, []byte(migrationMarker))
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if len(old) > 1 && old[0] == RouteScopedVersion {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "V4 marker is immutable")
	}
	return nil
}

// StageRouteActivation runs after the policy upgrade in the same indexed batch.
func (s *pebbleStore) StageRouteActivation(ctx context.Context, r RouteActivationRecord) error {
	scope := s.raftEntryScopeFrom(ctx)
	if !validMigrationDrainScope(scope, r.Entry.Index) {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	body, err := r.MarshalBinary()
	if err != nil {
		return scope.fail(err)
	}
	old, err := s.ReadRaftControlMetadata(ctx, []byte(migrationMarker))
	if err != nil || !bytes.Equal(old, []byte{byte(raftbootstrap.PolicyAdoptionVersion)}) {
		return scope.fail(errors.Join(ErrMigrationDrainEvidenceUnavailable, err))
	}
	if err := s.checkRoutePublication(ctx, r); err != nil {
		return scope.fail(err)
	}
	if r.DedicatedControl {
		if err := s.checkV4ActivationEmpty(ctx, scope.batch); err != nil {
			return scope.fail(err)
		}
	}
	return scope.writeControlMetadata([]byte(RaftControlMetadataPrefix+migrationMarker), body, false)
}

func (s *pebbleStore) checkRoutePublication(ctx context.Context, r RouteActivationRecord) error {
	inventory, err := s.readDrainInventory(ctx)
	if err != nil {
		return err
	}
	raw, err := s.ReadRaftControlMetadata(ctx, mvccActivationKey)
	if err != nil {
		return errors.WithStack(err)
	}
	logical, err := decodeMVCCActivation(raw)
	if err != nil {
		return err
	}
	if err := r.VerifyCut(logical, inventory, r.Entry.Index); err != nil {
		return err
	}
	return s.checkRoutePolicyUpgrade(ctx, r)
}

func (s *pebbleStore) checkRoutePolicyUpgrade(ctx context.Context, r RouteActivationRecord) error {
	id := raftbootstrap.Identity{Group: r.Entry.Group, Cluster: r.Entry.Lineage}
	key, err := raftbootstrap.PolicyMetadataKey(id)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := s.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.WithStack(err)
	}
	p, err := ParseMigrationReaderPolicy(raw)
	if err != nil || p.Version != raftbootstrap.PolicyRouteVersion || p.Identity != id || p.Configuration.Index != r.Entry.ConfigurationIndex {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func (s *pebbleStore) readMigrationControl(db pebble.Reader, name string) ([]byte, error) {
	key := s.keys.meta([]byte(RaftControlMetadataPrefix + name))
	raw, closer, err := db.Get(key)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	body, err := s.decodeRaftControlValue(key, raw)
	return body, errors.Join(err, closer.Close())
}

func (s *pebbleStore) routeRecord(db pebble.Reader) (RouteActivationRecord, error) {
	body, err := s.readMigrationControl(db, migrationMarker)
	if errors.Is(err, pebble.ErrNotFound) {
		return RouteActivationRecord{}, nil
	}
	if err != nil {
		return RouteActivationRecord{}, err
	}
	if len(body) == 1 && body[0] > 0 && body[0] < RouteScopedVersion {
		return RouteActivationRecord{}, nil
	}
	r, err := DecodeRouteActivationRecord(body)
	return r, errors.Wrap(err, "unsupported migration version identity reader/apply floor")
}

func (s *pebbleStore) verifyRouteRecord(db pebble.Reader, r RouteActivationRecord, index uint64) error {
	logical, present, err := s.readMVCCActivation(db)
	if err != nil || !present {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	body, err := s.readMigrationControl(db, migrationDrainInventoryKey)
	if err != nil {
		return err
	}
	inventory, err := decodeMigrationDrainInventory(body)
	if err != nil {
		return err
	}
	if err := r.VerifyCut(logical, inventory, index); err != nil {
		return err
	}
	if err := s.verifyRouteEpoch(db); err != nil {
		return err
	}
	// Indexed entry reads see the apply batch. Its writers account for
	// changes incrementally. Only recount an image on a durable reader.
	if _, applying := db.(*pebble.Batch); r.DedicatedControl && !applying {
		return s.verifyNativeV4Controls(db)
	}
	return nil
}

func (s *pebbleStore) routeAppliedIndex(db pebble.Reader) (uint64, error) {
	applied, closer, err := db.Get(s.keys.meta(metaAppliedIndexBytes))
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(applied) != timestampSize {
		return 0, errors.Join(ErrMigrationDrainEvidenceUnavailable, closer.Close())
	}
	index := binary.LittleEndian.Uint64(applied)
	return index, errors.WithStack(closer.Close())
}

func (s *pebbleStore) verifyRouteEpoch(db pebble.Reader) error {
	raw, err := s.readMigrationControl(db, versionAdoptionMetadataKey)
	if err != nil {
		return err
	}
	epoch, err := decodeVersionAdoptionEpoch(raw)
	if err != nil || epoch == 0 {
		return errors.Join(ErrVersionRetirementUnavailable, err)
	}
	return nil
}

func (s *pebbleStore) verifyRouteSnapshot(candidate pebble.Reader, index uint64) error {
	old, err := s.routeRecord(s.db)
	if err != nil {
		return err
	}
	next, err := s.routeRecord(candidate)
	if err != nil {
		return err
	}
	if !routeSnapshotCompatible(old, next, index) {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "Raft snapshot crosses V4 cut without matching activation")
	}
	return nil
}

// Without an independent Raft index the stream cannot prove that it is a
// legitimate rewind to before activation. Never discard a live route cut.
func (s *pebbleStore) verifyUnindexedRouteRestore(candidate *pebbleStore) error {
	old, err := s.routeRecord(s.db)
	if err != nil {
		return err
	}
	next, err := candidate.routeRecord(candidate.db)
	if err != nil {
		return err
	}
	if old.Entry.Index != 0 && old != next {
		return errors.WithStack(ErrMigrationDrainEvidenceUnavailable)
	}
	if next.Entry.Index == 0 {
		return nil
	}
	logical, present, err := s.readMVCCActivation(s.db)
	if err != nil || (present && logical != next.Logical) {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	return nil
}

func routeSnapshotCompatible(old, next RouteActivationRecord, index uint64) bool {
	if next.Entry.Index > index {
		return false
	}
	if old.Entry.Index == 0 {
		return true
	}
	if index < old.Entry.Index {
		return next.Entry.Index == 0
	}
	return old == next
}

func (s *pebbleStore) verifyRoutePolicy(key, body []byte, r RouteActivationRecord, applied uint64) (bool, error) {
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix))
	if !bytes.HasPrefix(key, prefix) {
		return false, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return verifyRoutePolicyRow(key[len(prefix):], body, r, applied)
}

func verifyRoutePolicyRow(key, body []byte, r RouteActivationRecord, applied uint64) (bool, error) {
	p, err := ParseMigrationReaderPolicy(body)
	if err != nil {
		return false, err
	}
	if p.Version != raftbootstrap.PolicyRouteVersion {
		return false, nil
	}
	expected, err := raftbootstrap.PolicyMetadataKey(p.Identity)
	if err != nil {
		return false, errors.WithStack(err)
	}
	if !bytes.Equal(key, expected) ||
		p.Identity.Group != r.Entry.Group || p.Identity.Cluster != r.Entry.Lineage || p.Configuration.Index < r.Entry.ConfigurationIndex || !p.WithinApplied(applied) {
		return false, errors.Wrap(raftbootstrap.ErrInconsistent, "V4 policy and activation disagree")
	}
	return true, nil
}
