package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const routeActivationKey = "migration-v4-activation"

const MigrationVersionIdentityMarkerKey = "migration-version-identity"

func ValidMigrationVersionIdentityMarker(raw []byte) bool {
	return len(raw) == 1 && raw[0] == 1
}

func ReadRouteActivationRecord(ctx context.Context, st RaftControlMetadataStore) (RouteActivationRecord, error) {
	raw, err := st.ReadRaftControlMetadata(ctx, []byte(routeActivationKey))
	if err != nil {
		return RouteActivationRecord{}, errors.WithStack(err)
	}
	return DecodeRouteActivationRecord(raw)
}

type routeActivationStageKey struct{}

// RouteActivationStore requires an indexed Pebble entry. The FSM authenticates
// the exact command and native configuration before staging the reader floor.
type RouteActivationStore interface {
	StageRouteActivation(context.Context, RouteActivationRecord, [32]byte, func([32]byte) error) error
}

func (s *pebbleStore) StageRouteActivation(ctx context.Context, r RouteActivationRecord, fence [32]byte, authorize func([32]byte) error) error {
	sc := s.raftEntryScopeFrom(ctx)
	if !validMigrationDrainScope(sc, r.Entry.Index) {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if authorize == nil {
		return sc.fail(errors.WithStack(ErrMigrationDrainEvidenceUnavailable))
	}
	attempt, err := s.VerifiedMigrationDrainAttempt(ctx, r.Entry.Index, fence)
	if err != nil {
		return sc.fail(err)
	}
	if err := authorize(attempt); err != nil {
		return sc.fail(err)
	}
	if attempt != r.Attempt || sc.dataAttempted || sc.touched || sc.batch.Count() != 0 {
		return sc.fail(errors.WithStack(ErrMigrationDrainEvidenceUnavailable))
	}
	if err := s.stageRouteActivation(ctx, r); err != nil {
		return sc.fail(err)
	}
	return nil
}

func (s *pebbleStore) stageRouteActivation(ctx context.Context, r RouteActivationRecord) error {
	body, err := r.MarshalBinary()
	if err != nil {
		return err
	}
	if _, err := s.ReadRaftControlMetadata(ctx, []byte(routeActivationKey)); !errors.Is(err, ErrKeyNotFound) {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	id := raftbootstrap.Identity{Group: r.Entry.Group, Cluster: r.Entry.Lineage}
	key, err := raftbootstrap.PolicyMetadataKey(id)
	if err != nil {
		return errors.WithStack(err)
	}
	prior, err := s.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return err
	}
	policy, err := raftbootstrap.ParsePolicyRecord(prior)
	if err != nil || !canActivateRoute(policy, id) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	policy.Version = raftbootstrap.PolicyRouteVersion
	policy.Generation++
	policy.RouteActivation = sha256.Sum256(body)
	encoded, err := raftbootstrap.MarshalPolicyRecord(policy)
	if err != nil {
		return errors.WithStack(err)
	}
	ctx = context.WithValue(ctx, routeActivationStageKey{}, true)
	if err := s.StageRaftControlMetadata(ctx, []byte(routeActivationKey), body); err != nil {
		return err
	}
	if err := s.StageRaftControlMetadata(ctx, key, encoded); err != nil {
		return err
	}
	return VerifyRoutePolicy(ctx, s, policy, r.Entry.Index)
}

func canActivateRoute(policy raftbootstrap.PolicyRecord, id raftbootstrap.Identity) bool {
	return policy.Version == raftbootstrap.PolicyVersion && policy.Identity == id &&
		policy.Generation != math.MaxUint64 && policy.Reservation == nil
}

func (s *pebbleStore) validatePebbleControlStage(ctx context.Context, key, value []byte) ([]byte, error) {
	physical, err := validateRaftControlStage(ctx, key, value)
	if err != nil {
		return nil, err
	}
	return physical, s.guardRoutePolicy(ctx, key, value)
}

// A V4 group has fixed membership. Normal policy writes cannot install,
// overwrite or remove its reader floor, including later in the same batch.
func (s *pebbleStore) guardRoutePolicy(ctx context.Context, key, value []byte) error {
	fixedMarkerChange := bytes.Equal(key, []byte(MigrationVersionIdentityMarkerKey)) && !ValidMigrationVersionIdentityMarker(value)
	if (!bytes.HasPrefix(key, []byte("P/")) && !fixedMarkerChange) || ctx.Value(routeActivationStageKey{}) == true {
		return nil
	}
	if p, err := raftbootstrap.ParsePolicyRecord(value); err == nil && p.Version == raftbootstrap.PolicyRouteVersion {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	_, err := s.ReadRaftControlMetadata(ctx, []byte(routeActivationKey))
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	return errors.Join(ErrRaftControlScopeRequired, err)
}

// ReadRoutePolicy checks the immutable binding on the serving path. The
// full predecessor inventory is checked at activation, reopen and restore.
func ReadRoutePolicy(ctx context.Context, st RaftControlMetadataStore) (raftbootstrap.PolicyRecord, uint64, error) {
	var zero raftbootstrap.PolicyRecord
	raw, err := st.ReadRaftControlMetadata(ctx, []byte(routeActivationKey))
	if err != nil {
		return zero, 0, errors.WithStack(err)
	}
	record, err := DecodeRouteActivationRecord(raw)
	if err != nil {
		return zero, 0, err
	}
	id := raftbootstrap.Identity{Group: record.Entry.Group, Cluster: record.Entry.Lineage}
	key, err := raftbootstrap.PolicyMetadataKey(id)
	if err != nil {
		return zero, 0, errors.WithStack(err)
	}
	encoded, err := readActivatedPolicy(ctx, st, key)
	if err != nil {
		return zero, 0, errors.WithStack(err)
	}
	policy, err := raftbootstrap.ParsePolicyRecord(encoded)
	if err != nil || policy.Identity != id || policy.Version != raftbootstrap.PolicyRouteVersion ||
		policy.RouteActivation != sha256.Sum256(raw) || policy.Configuration.Index != record.Entry.ConfigurationIndex {
		return zero, 0, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return policy, record.Entry.Index, nil
}

// Once activation exists, a missing policy is not a legacy configuration.
func readActivatedPolicy(ctx context.Context, st RaftControlMetadataStore, key []byte) ([]byte, error) {
	encoded, err := st.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		return nil, raftbootstrap.ErrInconsistent
	}
	return encoded, errors.WithStack(err)
}

// VerifyRoutePolicy must run against one stable cut (indexed apply or startup).
func VerifyRoutePolicy(ctx context.Context, st RaftControlMetadataStore, policy raftbootstrap.PolicyRecord, applied uint64) error {
	return verifyRouteProof(func(key string) ([]byte, error) {
		return st.ReadRaftControlMetadata(ctx, []byte(key))
	}, policy, applied)
}

func verifyRouteProof(read func(string) ([]byte, error), policy raftbootstrap.PolicyRecord, applied uint64) error {
	raw, err := read(routeActivationKey)
	if err != nil || policy.Version != raftbootstrap.PolicyRouteVersion || policy.RouteActivation != sha256.Sum256(raw) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	r, err := DecodeRouteActivationRecord(raw)
	if err != nil || policy.Identity.Group != r.Entry.Group || policy.Identity.Cluster != r.Entry.Lineage ||
		policy.Configuration.Index != r.Entry.ConfigurationIndex || policy.ActivationIndex >= r.Entry.Index {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return verifyRoutePredecessor(read, r, applied)
}

func verifyRoutePredecessor(read func(string) ([]byte, error), r RouteActivationRecord, applied uint64) error {
	fixed, err := read(MigrationVersionIdentityMarkerKey)
	if err != nil || !ValidMigrationVersionIdentityMarker(fixed) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	logicalBytes, err := read(string(mvccActivationKey))
	if err != nil || !bytes.Equal(logicalBytes, r.Logical.encode()) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	inventoryBytes, err := read(migrationDrainInventoryKey)
	if err != nil {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	inventory, err := decodeMigrationDrainInventory(inventoryBytes)
	if err != nil {
		return err
	}
	return r.VerifyCut(r.Logical, inventory, applied)
}

func (s *pebbleStore) routeControlReader(db pebble.Reader) func(string) ([]byte, error) {
	return func(name string) ([]byte, error) {
		key := s.keys.meta([]byte(RaftControlMetadataPrefix + name))
		raw, closer, err := db.Get(key)
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, ErrKeyNotFound
		}
		if err != nil {
			return nil, errors.WithStack(err)
		}
		value, err := s.decodeRaftControlValue(key, raw)
		return value, errors.Join(err, closer.Close())
	}
}

func (s *pebbleStore) verifyRecoveredRoute(db pebble.Reader, applied uint64) ([]byte, error) {
	read := s.routeControlReader(db)
	raw, err := read(routeActivationKey)
	if errors.Is(err, ErrKeyNotFound) {
		return nil, s.checkAbsentRoute(db)
	}
	if err != nil {
		return nil, err
	}
	r, err := DecodeRouteActivationRecord(raw)
	if err != nil {
		return nil, err
	}
	key, err := raftbootstrap.PolicyMetadataKey(raftbootstrap.Identity{Group: r.Entry.Group, Cluster: r.Entry.Lineage})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	encoded, err := read(string(key))
	if err != nil {
		return nil, err
	}
	policy, err := raftbootstrap.ParsePolicyRecord(encoded)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return raw, verifyRouteProof(read, policy, applied)
}

func (s *pebbleStore) checkAbsentRoute(db pebble.Reader) (err error) {
	logical, present, err := s.readMVCCActivation(db)
	if err != nil {
		return err
	}
	id := raftbootstrap.Identity{Group: logical.Group, Cluster: logical.Lineage}
	// The policy can survive the loss of both activation records. In
	// that case there is no trusted identity for a point lookup.
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + "P/"))
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for ok := iter.First(); ok; ok = iter.Next() {
		// P/ also contains opaque TSO records. Only a cluster UUID and
		// big-endian group number form a PolicyMetadataKey.
		if len(iter.Key()) != len(prefix)+len(raftbootstrap.UUID{})+timestampSize {
			continue
		}
		if err := s.checkPreRoutePolicy(iter, id, present); err != nil {
			return err
		}
	}
	return errors.WithStack(iter.Error())
}

func (s *pebbleStore) checkPreRoutePolicy(iter *pebble.Iterator, id raftbootstrap.Identity, present bool) error {
	raw, err := iter.ValueAndErr()
	if err != nil {
		return errors.WithStack(err)
	}
	encoded, err := s.decodeRaftControlValue(iter.Key(), raw)
	if err != nil {
		return err
	}
	policy, err := raftbootstrap.ParsePolicyRecord(encoded)
	if err != nil || policy.Version != raftbootstrap.PolicyVersion || (present && policy.Identity != id) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	key, err := raftbootstrap.PolicyMetadataKey(policy.Identity)
	if err != nil || !bytes.Equal(iter.Key(), s.keys.meta(append([]byte(RaftControlMetadataPrefix), key...))) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
