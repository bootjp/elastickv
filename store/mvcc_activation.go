package store

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/encryption"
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
	return true, nil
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
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		var dbRecoveryZero0 MVCCActivation
		var dbRecoveryZero1 bool
		return dbRecoveryZero0, dbRecoveryZero1, err
	}
	return s.readMVCCActivation(s.raftEntryReader(ctx))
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
	a, have, err := s.readMVCCActivation(s.db)
	if err != nil {
		return 0, err
	}
	index, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return 0, err
	}
	if _, err := s.verifyRecoveredRoute(s.db, index); err != nil {
		return 0, err
	}
	if !have {
		return 0, nil
	}
	if !present || a.Index > index {
		return 0, errors.New("MVCC activation is ahead of the durable FSM index")
	}
	return a.Index, nil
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

func (s *pebbleStore) verifySnapshotRoute(candidate *pebbleStore, index uint64) error {
	proof, err := candidate.verifyRecoveredRoute(candidate.db, index)
	if err != nil {
		return err
	}
	current, err := s.routeControlReader(s.db)(routeActivationKey)
	if err == nil && !bytes.Equal(current, proof) {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "snapshot removes or changes route activation")
	}
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	return nil
}

func (s *pebbleStore) verifySnapshotMVCCActivation(candidate pebble.Reader, index uint64) error {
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

// ProbeOfflineMVCCActivation reads a synchronized v2 activation
// under the caller's exclusive Raft directory ownership.
func ProbeOfflineMVCCActivation(dir string, cipher *encryption.Cipher) (activation MVCCActivation, err error) {
	if err := recoverPebbleRestoreBackup(dir); err != nil {
		return activation, err
	}
	keys := pebbleMemComparableKeys
	if err := validatePebbleV2Format(dir); err != nil {
		return activation, err
	}
	db, err := openMigrationDB(dir, keys.comparer())
	if err != nil {
		return activation, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	view := pebbleStore{keys: keys, cipher: cipher}
	activation, present, err := view.readMVCCActivation(db)
	if err != nil {
		return activation, err
	}
	if !present {
		return activation, errors.New("the v2 FSM does not contain a committed MVCC activation")
	}
	return activation, nil
}

// NativeMVCCHistory distinguishes fresh groups from activated and externally
// rebased lineages, which retain their existing authorization requirements.
func (s *pebbleStore) NativeMVCCHistory() bool {
	return s.protectedMVCC == nil && s.mvccActivationIndex.Load() == 0 && !s.mvccRebasedLogicalRules.Load()
}

// RequiresExactHistoryPlan keeps online splits and previously activated groups
// on replicated plans. A staged-only import has no online capture manifest
// to bind a hold to. It uses the native v2 staged range and cursor.
func RequiresExactHistoryPlan(ctx context.Context, st MVCCStore, job uint64) (bool, error) {
	if _, logical := st.(MVCCHistoryRuleReader); !logical {
		return false, nil
	}
	native, ok := st.(interface{ NativeMVCCHistory() bool })
	if !ok || !native.NativeMVCCHistory() {
		return true, nil
	}
	// Only an absent manifest is a deterministic negative. A local read
	// failure must not make one voter skip a committed native operation.
	if _, err := ReadOnlineMigrationTarget(ctx, st, job); !errors.Is(err, ErrKeyNotFound) {
		return err == nil, errors.WithStack(err)
	}
	_, err := ReadOnlineMigrationSession(ctx, st, job)
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, errors.WithStack(err)
}
