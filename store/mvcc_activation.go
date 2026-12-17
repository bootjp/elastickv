package store

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const mvccActivationSize = 1 + 4*8 + 16 + 32

var ErrMVCCHistoryNotDrained = errors.New("legacy MVCC history jobs must finish before activation")

var mvccActivationKey = []byte("mvcc-format/activation")

// This physical namespace was reserved before v2. A new _meta_ key could
// alias an existing v1 user version (whose trailing bytes encode its TS).
var mvccRebasedLogicalRulesKey = []byte(RaftControlMetadataPrefix + "mvcc-format/rebased-logical-rules")

// MVCCActivation identifies the committed Raft entry that separates the old
// apply rules from the logical rules. It is part of the FSM snapshot.
type MVCCActivation struct {
	Group, Index, Term, ConfigurationIndex uint64
	Lineage                                [16]byte
	EntryDigest                            [32]byte
}

type MVCCActivationStore interface {
	ReadMVCCActivation(context.Context) (MVCCActivation, bool, error)
	StageMVCCActivation(context.Context, MVCCActivation) error
}

// MVCCHistoryRuleReader reports the effective key-history semantics after an
// external restore, even before the destination lineage commits activation.
type MVCCHistoryRuleReader interface {
	ReadMVCCHistoryLogicalRules(context.Context) (bool, error)
}

func (s *pebbleStore) ReadMVCCHistoryLogicalRules(ctx context.Context) (bool, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, errors.WithStack(err)
	}
	return s.usesLogicalMVCCRules(), nil
}

func (a MVCCActivation) valid() bool {
	return a.Index > a.ConfigurationIndex && a.ConfigurationIndex != 0 && a.Term != 0 &&
		a.Lineage != [16]byte{} && a.EntryDigest != [32]byte{}
}

func (a MVCCActivation) encode() []byte {
	buf := make([]byte, 1, mvccActivationSize)
	buf[0] = 1
	buf = binary.BigEndian.AppendUint64(buf, a.Group)
	buf = binary.BigEndian.AppendUint64(buf, a.Index)
	buf = binary.BigEndian.AppendUint64(buf, a.Term)
	buf = binary.BigEndian.AppendUint64(buf, a.ConfigurationIndex)
	buf = append(buf, a.Lineage[:]...)
	return append(buf, a.EntryDigest[:]...)
}

func decodeMVCCActivation(buf []byte) (MVCCActivation, error) {
	if len(buf) != mvccActivationSize || buf[0] != 1 {
		return MVCCActivation{}, errors.New("invalid MVCC activation record")
	}
	a := MVCCActivation{
		Group:              binary.BigEndian.Uint64(buf[1:9]),
		Index:              binary.BigEndian.Uint64(buf[9:17]),
		Term:               binary.BigEndian.Uint64(buf[17:25]),
		ConfigurationIndex: binary.BigEndian.Uint64(buf[25:33]),
	}
	copy(a.Lineage[:], buf[33:49])
	copy(a.EntryDigest[:], buf[49:])
	if !a.valid() {
		return MVCCActivation{}, errors.New("incomplete MVCC activation provenance")
	}
	return a, nil
}

func (s *pebbleStore) ReadMVCCActivation(ctx context.Context) (MVCCActivation, bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return MVCCActivation{}, false, err
	}
	defer s.dbMu.RUnlock()
	db := s.raftEntryReader(ctx)
	if err := s.verifyMigrationReaderFloor(db); err != nil {
		return MVCCActivation{}, false, err
	}
	return s.readMVCCActivation(db)
}

// ProbeOfflineMVCCActivation reads a synchronized v1 activation
// under the caller's exclusive Raft directory ownership.
func ProbeOfflineMVCCActivation(dir string, cipher *encryption.Cipher) (activation MVCCActivation, err error) {
	if err := recoverPebbleRestoreBackup(dir); err != nil {
		return activation, err
	}
	keys, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return activation, err
	}
	if keys != pebbleLegacyKeys {
		return activation, errors.New("MVCC provisioning requires the original v1 FSM")
	}
	db, err := openMigrationDB(dir, keys.comparer(), true)
	if err != nil {
		return activation, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	view := pebbleStore{keys: keys, cipher: cipher}
	if err := view.verifyMigrationReaderFloor(db); err != nil {
		return activation, err
	}
	activation, present, err := view.readMVCCActivation(db)
	if err != nil {
		return activation, err
	}
	if !present {
		return activation, errors.New("the v1 FSM does not contain a committed MVCC activation")
	}
	return activation, nil
}

// readMVCCActivation also serves store open and snapshot exchange. The caller
// holds dbMu across obtaining the view and interpreting its physical keys.
func (s *pebbleStore) readMVCCActivation(db pebble.Reader) (MVCCActivation, bool, error) {
	key, err := raftControlKey(mvccActivationKey)
	if err != nil {
		return MVCCActivation{}, false, err
	}
	key = s.keys.meta(key)
	raw, closer, err := db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return MVCCActivation{}, false, nil
	}
	if err != nil {
		return MVCCActivation{}, false, errors.WithStack(err)
	}
	body, err := s.decodeRaftControlValue(key, raw)
	if err := errors.Join(err, closer.Close()); err != nil {
		return MVCCActivation{}, false, err
	}
	a, err := decodeMVCCActivation(body)
	return a, err == nil, err
}

func (s *pebbleStore) StageMVCCActivation(ctx context.Context, a MVCCActivation) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.controlOnly || scope.appliedIndex != a.Index || !a.valid() {
		return errors.New("MVCC activation requires the matching Raft entry")
	}
	existing, present, err := s.ReadMVCCActivation(ctx)
	if err != nil {
		return scope.fail(err)
	}
	if present {
		if existing != a {
			return scope.fail(errors.New("MVCC activation already recorded at a different Raft cut"))
		}
		return nil
	}
	if err := s.checkLegacyMVCCHistoryDrained(); err != nil {
		return scope.fail(err)
	}
	if err := s.StageRaftControlMetadata(ctx, mvccActivationKey, a.encode()); err != nil {
		return err
	}
	scope.mvccActivationIndex = a.Index
	return nil
}

func (s *pebbleStore) checkLegacyMVCCHistoryDrained() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	return s.checkLegacyMVCCHistoryDrainedAfterOpen()
}

func (s *pebbleStore) loadMVCCActivationIndex() (uint64, error) {
	if err := s.verifyMigrationReaderFloor(s.db); err != nil {
		return 0, err
	}
	a, have, err := s.readMVCCActivation(s.db)
	if err != nil || !have {
		return 0, err
	}
	index, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return 0, err
	}
	if !present || a.Index > index {
		return 0, errors.New("MVCC activation is ahead of the durable FSM index")
	}
	return a.Index, nil
}

func (s *pebbleStore) usesLogicalMVCCRules() bool {
	return s.keys == pebbleMemComparableKeys || s.mvccActivationIndex.Load() != 0 || s.mvccRebasedLogicalRules.Load()
}

func (s *pebbleStore) loadMVCCRebasedLogicalRules() error {
	rebased, err := s.readMVCCRebasedLogicalRules()
	if err != nil {
		return err
	}
	s.mvccRebasedLogicalRules.Store(rebased)
	return nil
}

func (s *pebbleStore) readMVCCRebasedLogicalRules() (bool, error) {
	raw, closer, err := s.db.Get(s.keys.meta(mvccRebasedLogicalRulesKey))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if !validMVCCRebasedLogicalRulesValue(raw) {
		return false, errors.Join(errors.New("invalid rebased MVCC logical-rules marker"), closer.Close())
	}
	if err := closer.Close(); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

func validMVCCRebasedLogicalRulesValue(raw []byte) bool {
	row, err := decodeValue(raw)
	return err == nil && !row.Tombstone && row.ExpireAt == 0 && row.EncState == encStateCleartext &&
		len(row.Value) == 1 && row.Value[0] == 1
}

func (s *pebbleStore) verifySnapshotMVCCActivation(candidate pebble.Reader, index uint64) error {
	if err := s.verifyRouteSnapshot(candidate, index); err != nil {
		return err
	}
	if err := s.verifyMigrationReaderFloor(candidate); err != nil {
		return err
	}
	return s.verifySnapshotLogicalActivation(candidate, index)
}

func (s *pebbleStore) verifySnapshotLogicalActivation(candidate pebble.Reader, index uint64) error {
	activation := s.mvccActivationIndex.Load()
	if activation == 0 || index < activation {
		return nil
	}
	old, present, err := s.readMVCCActivation(s.db)
	if err != nil {
		return err
	}
	if !present || old.Index != activation {
		return errors.New("active FSM's MVCC activation record is inconsistent")
	}
	next, present, err := s.readMVCCActivation(candidate)
	if err != nil {
		return err
	}
	if !present || next != old {
		return errors.New("Raft snapshot crosses the MVCC activation without its matching proof")
	}
	return nil
}

func (s *pebbleStore) checkLegacyMVCCHistoryDrainedAfterOpen() error {
	retired, err := s.readMigrationRetiredJobs()
	if err != nil {
		return err
	}
	promotions, err := s.readPebblePromotionStates()
	if err != nil {
		return err
	}
	for id, promotion := range promotions {
		if _, done := retired[id]; !done && !promotion.Done {
			return errors.WithStack(ErrMVCCHistoryNotDrained)
		}
	}
	ownership, err := s.readMigrationOwnership()
	if err != nil {
		return err
	}
	for _, state := range ownership {
		if _, done := retired[state.JobID]; !done && state.Staged {
			return errors.WithStack(ErrMVCCHistoryNotDrained)
		}
	}
	return nil
}

// The physical encoding and logical MVCC activation do not establish migration
// replay capability. Inspect the marker and every identity-scoped policy in
// this generation, even on first install when there is no predecessor proof.
func (s *pebbleStore) verifyMigrationReaderFloor(db pebble.Reader) (err error) {
	r, err := s.routeRecord(db)
	if err != nil {
		return err
	}
	var applied uint64
	if r.Entry.Index != 0 {
		applied, err = s.routeAppliedIndex(db)
		if err != nil {
			return err
		}
		if err := s.verifyRouteRecord(db, r, applied); err != nil {
			return err
		}
	}
	// Recount a durable image at open and replacement. Indexed writers
	// account for subsequent changes in the same batch as the mutation.
	if _, applying := db.(*pebble.Batch); r.DedicatedControl && !applying {
		if err := s.verifyNativeV4Controls(db); err != nil {
			return err
		}
	}
	return s.verifyReaderPolicies(db, r, applied)
}

func (s *pebbleStore) verifyReaderPolicies(db pebble.Reader, r RouteActivationRecord, applied uint64) (err error) {
	var found bool
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + "P/"))
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for ok := iter.First(); ok; ok = iter.Next() {
		if len(iter.Key()) != len(prefix)+len(raftbootstrap.UUID{})+8 {
			continue
		}
		raw, err := iter.ValueAndErr()
		if err != nil {
			return errors.WithStack(err)
		}
		body, err := s.decodeRaftControlValue(iter.Key(), raw)
		if err != nil {
			return err
		}
		matched, err := s.verifyRoutePolicy(iter.Key(), body, r, applied)
		if err != nil {
			return err
		}
		found = found || matched
	}
	if r.Entry.Index != 0 && !found {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "missing V4 policy")
	}
	return errors.WithStack(iter.Error())
}

// ParseMigrationReaderPolicy checks this binary's apply capability independently
// of the policy codec, which may learn to decode future versions first.
func ParseMigrationReaderPolicy(raw []byte) (raftbootstrap.PolicyRecord, error) {
	policy, err := raftbootstrap.ParsePolicyRecord(raw)
	if err != nil {
		return raftbootstrap.PolicyRecord{}, errors.Wrap(err, "verify migration reader/apply policy floor")
	}
	if policy.Version > raftbootstrap.PolicyRouteVersion {
		return raftbootstrap.PolicyRecord{}, errors.Wrap(raftbootstrap.ErrUnsupported, "migration reader/apply policy floor")
	}
	return policy, nil
}
