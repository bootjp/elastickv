package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// RedisFencePrefixes are storage prefixes used only for Redis collection OCC
// fences. Return a copy to prevent callers from changing namespace rules.
func RedisFencePrefixes() [4]string {
	return [4]string{"!redis|txn-wide-hash|", "!redis|txn-wide-set|", "!redis|txn-wide-list|", "!redis|txn-wide-zset|"}
}

func IsRedisFenceKey(key []byte) bool {
	for _, prefix := range RedisFencePrefixes() {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return true
		}
	}
	return false
}

const redisFenceGCMetadataSuffix = "redis-fence-gc/v1"
const redisFenceGCHeaderBytes = 32

// RedisFenceValue is written by the Redis adapter for new OCC fences. Empty
// values in the legacy namespace cannot attest to their origin.
const RedisFenceValue = "\x00elastickv:redis-occ-fence:v1"
const redisFenceGCTombstoneValue = "\x00elastickv:redis-occ-retired:v1"

var redisFenceGCMetadataKey = []byte(RaftControlMetadataPrefix + redisFenceGCMetadataSuffix)

// RedisFenceGCProgress is persisted with the logical batch. ReadFloor stands
// in for the timestamps of reclaimed fences during conflict validation.
type RedisFenceGCProgress struct {
	Sequence    uint64
	ActivatedAt uint64
	ReadFloor   uint64
	Retired     uint64
	Cursor      []byte
}

type RedisFenceGCStateReader interface {
	RedisFenceGCProgress(context.Context) (RedisFenceGCProgress, error)
}

func decodeRedisFenceGCProgress(raw []byte) (RedisFenceGCProgress, error) {
	if len(raw) < redisFenceGCHeaderBytes {
		return RedisFenceGCProgress{}, errors.New("store: invalid Redis fence GC state")
	}
	return RedisFenceGCProgress{
		Sequence: binary.BigEndian.Uint64(raw[:8]), ReadFloor: binary.BigEndian.Uint64(raw[8:16]),
		Retired:     binary.BigEndian.Uint64(raw[16:24]),
		ActivatedAt: binary.BigEndian.Uint64(raw[24:redisFenceGCHeaderBytes]),
		Cursor:      bytes.Clone(raw[redisFenceGCHeaderBytes:]),
	}, nil
}

func encodeRedisFenceGCProgress(state RedisFenceGCProgress) []byte {
	buf := binary.BigEndian.AppendUint64(nil, state.Sequence)
	buf = binary.BigEndian.AppendUint64(buf, state.ReadFloor)
	buf = binary.BigEndian.AppendUint64(buf, state.Retired)
	buf = binary.BigEndian.AppendUint64(buf, state.ActivatedAt)
	return append(buf, state.Cursor...)
}

func (s *pebbleStore) RedisFenceGCProgress(ctx context.Context) (RedisFenceGCProgress, error) {
	if err := s.lockOpenDB(); err != nil {
		return RedisFenceGCProgress{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return RedisFenceGCProgress{}, err
	}
	return s.redisFenceGCProgressWith(s.raftEntryReader(ctx))
}

func (s *pebbleStore) redisFenceGCProgressWith(r pebble.Reader) (RedisFenceGCProgress, error) {
	raw, closer, err := r.Get(s.keys.meta(redisFenceGCMetadataKey))
	if errors.Is(err, pebble.ErrNotFound) {
		return RedisFenceGCProgress{}, nil
	}
	if err != nil {
		return RedisFenceGCProgress{}, errors.WithStack(err)
	}
	value, err := s.decodeRaftControlValue(s.keys.meta(redisFenceGCMetadataKey), raw)
	err = errors.Join(err, errors.WithStack(closer.Close()))
	if err != nil {
		return RedisFenceGCProgress{}, err
	}
	return decodeRedisFenceGCProgress(value)
}

// RedisFenceRetirement identifies a version observed by the leader. A rewrite
// at the same timestamp must be ruled out by the caller's ingress protocol.
type RedisFenceRetirement struct {
	Key      []byte
	CommitTS uint64
}

type RedisFenceGCBatch struct {
	ConfigurationIndex uint64
	ExpectedSequence   uint64
	// Zero selects the original full-range admission rule for existing Raft entries.
	CatalogGroupID uint64 `json:",omitempty"`
	NextCursor     []byte
	Candidates     []RedisFenceRetirement
	Legacy         *LegacyRedisFenceBatch `json:",omitempty"`
}

// StageRedisFenceGC requires a Raft entry scope. The caller owns the proof
// that these namespaces contain Redis fences, that old raw readers are
// excluded, and that the group cannot migrate the data without its floor.
func (s *pebbleStore) StageRedisFenceGC(ctx context.Context, cmd RedisFenceGCBatch) (RedisFenceGCProgress, error) {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return RedisFenceGCProgress{}, s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}

	progress, err := s.RedisFenceGCProgress(ctx)
	if err != nil || progress.Sequence != cmd.ExpectedSequence {
		return progress, err
	}
	if err := validateRedisFenceGCBatch(cmd); err != nil {
		return RedisFenceGCProgress{}, err
	}

	if err := s.checkMVCCHistoryUnheld(); err != nil {
		return progress, err
	}
	if err := s.stageRedisFenceGCEffect(ctx, scope, cmd, &progress); err != nil {
		return RedisFenceGCProgress{}, scope.fail(err)
	}
	progress.Sequence++
	progress.Cursor = bytes.Clone(cmd.NextCursor)
	if err := s.StageRaftControlMetadata(ctx, []byte(redisFenceGCMetadataSuffix), encodeRedisFenceGCProgress(progress)); err != nil {
		return RedisFenceGCProgress{}, err
	}
	return progress, nil
}

func (s *pebbleStore) stageRedisFenceGCEffect(ctx context.Context, scope *raftEntryScope, cmd RedisFenceGCBatch, progress *RedisFenceGCProgress) error {
	if progress.Sequence == 0 {
		if len(cmd.Candidates) != 0 || len(cmd.NextCursor) != 0 {
			return errors.WithStack(ErrInvalidRedisFenceGCBatch)
		}
		progress.ActivatedAt = s.LastCommitTS()
		return nil
	}
	return s.stageRedisFenceGCCandidates(ctx, scope, cmd.Candidates, progress)
}

func (s *pebbleStore) stageRedisFenceGCCandidates(ctx context.Context, scope *raftEntryScope, candidates []RedisFenceRetirement, progress *RedisFenceGCProgress) error {
	latest := s.LastCommitTS()
	for _, candidate := range candidates {
		if candidate.CommitTS <= progress.ActivatedAt || candidate.CommitTS > latest {
			continue
		}
		deleted, err := s.stageRetiredRedisFence(ctx, scope, candidate)
		if err != nil {
			return err
		}
		if deleted {
			progress.ReadFloor = max(progress.ReadFloor, candidate.CommitTS)
			progress.Retired++
		}
	}
	return nil
}

const MaxRedisFenceGCCandidates = 128
const MaxRedisFenceGCBatchBytes = 128 << 10

var ErrInvalidRedisFenceGCBatch = errors.New("store: invalid Redis fence GC batch")

func validateRedisFenceGCBatch(cmd RedisFenceGCBatch) error {
	if len(cmd.Candidates) > MaxRedisFenceGCCandidates || cmd.ExpectedSequence == math.MaxUint64 {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	size := len(cmd.NextCursor)
	for _, candidate := range cmd.Candidates {
		if !IsRedisFenceKey(candidate.Key) || candidate.CommitTS == 0 || candidate.CommitTS == math.MaxUint64 {
			return errors.WithStack(ErrInvalidRedisFenceGCBatch)
		}
		size += len(candidate.Key)
		if size > MaxRedisFenceGCBatchBytes {
			return errors.WithStack(ErrInvalidRedisFenceGCBatch)
		}
	}
	if size > MaxRedisFenceGCBatchBytes {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	return nil
}

func (s *pebbleStore) stageRetiredRedisFence(ctx context.Context, scope *raftEntryScope, candidate RedisFenceRetirement) (deleted bool, err error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		var dbRecoveryZero0 bool
		return dbRecoveryZero0, err
	}
	if scope.db != s.db {
		return false, errors.WithStack(ErrRaftEntryStoreSwapped)
	}
	iter, err := scope.batch.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(candidate.Key), UpperBound: s.keys.versionEnd(candidate.Key),
	})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, errors.WithStack(iter.Close())) }()
	iter.First()
	version, found, err := s.keys.seekInternalRecordVersion(ctx, iter, candidate.Key)
	if err != nil || !found || version != candidate.CommitTS {
		return false, err
	}
	return s.stageRedisFenceTombstone(scope.batch, iter)
}

func (s *pebbleStore) stageRedisFenceTombstone(batch *pebble.Batch, iter *pebble.Iterator) (bool, error) {
	raw, err := iter.ValueAndErr()
	if err != nil {
		return false, errors.WithStack(err)
	}
	value, err := decodeValueView(raw)
	if err != nil {
		return false, err
	}
	eligible, err := s.redisFenceValueMatches(iter.Key(), value, false)
	if err != nil || !eligible {
		return false, err
	}
	return s.writeRedisFenceGCTombstone(batch, iter.Key())
}

func (s *pebbleStore) writeRedisFenceGCTombstone(batch *pebble.Batch, key []byte) (bool, error) {
	// Replacing the observed internal version with a tombstone retains the
	// read/write conflict witness at the exact old timestamp. A separate
	// local compaction may subsequently remove it after the floor is visible.
	tombstone := encodeValue([]byte(redisFenceGCTombstoneValue), true, 0, encStateCleartext)
	if err := batch.Set(key, tombstone, nil); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

// redisFenceConflictFloorReader uses the same view as the OCC check and loads
// the retirement floor once, on the first fence in the set.
func (s *pebbleStore) redisFenceConflictFloorReader(reader pebble.Reader) func([]byte, uint64, bool) (uint64, bool, error) {
	var loaded bool
	var floor uint64
	var err error
	return func(key []byte, ts uint64, exists bool) (uint64, bool, error) {
		if !IsRedisFenceKey(key) {
			return ts, exists, nil
		}
		if !loaded {
			var progress RedisFenceGCProgress
			progress, err = s.redisFenceGCProgressWith(reader)
			floor, loaded = progress.ReadFloor, true
		}
		return max(ts, floor), exists || floor != 0, err
	}
}

// RedisFenceGCPage is a read-only plan. Cursor names the first raw key not yet
// visited. A nil cursor begins a new pass.
type RedisFenceGCPage struct {
	Candidates []RedisFenceRetirement
	Cursor     []byte
}

const redisFenceGCScanLimit = 512
const redisFenceGCScanPrefix = "!redis|txn-wide-"

func (s *pebbleStore) PlanRedisFenceGC(ctx context.Context, cursor []byte, physical bool) (RedisFenceGCPage, error) {
	if err := s.lockOpenDB(); err != nil {
		return RedisFenceGCPage{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return RedisFenceGCPage{}, err
	}
	_, retainedTS := s.compactionWatermarks()
	progress, err := s.redisFenceGCProgressWith(s.db)
	if err != nil {
		return RedisFenceGCPage{}, err
	}
	if physical && progress.ReadFloor != 0 {
		return s.scanRedisFenceGC(ctx, cursor, 0, min(retainedTS, progress.ReadFloor), true)
	}
	if physical || progress.Sequence == 0 || retainedTS <= progress.ActivatedAt {
		return RedisFenceGCPage{}, nil
	}
	return s.scanRedisFenceGC(ctx, cursor, progress.ActivatedAt, retainedTS, physical)
}

func (s *pebbleStore) scanRedisFenceGC(ctx context.Context, cursor []byte, after, through uint64, physical bool) (page RedisFenceGCPage, err error) {
	prefix := []byte(redisFenceGCScanPrefix)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: s.keys.prefixStart(prefix), UpperBound: keyUpperBound(s.keys.prefixStart(prefix))})
	if err != nil {
		return page, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, errors.WithStack(iter.Close())) }()
	keyBytes := 0
	for scanned, ok := 0, firstMaintenanceCursor(iter, cursor); ok; scanned, ok = scanned+1, iter.Next() {
		if err := ctx.Err(); err != nil {
			return RedisFenceGCPage{}, errors.WithStack(err)
		}
		if scanned >= redisFenceGCScanLimit {
			page.Cursor = redisFenceGCBoundedCursor(iter.Key())
			return page, nil
		}
		if len(iter.Key()) > MaxRedisFenceGCBatchBytes/2 {
			continue
		}
		if len(page.Candidates) >= MaxRedisFenceGCCandidates || keyBytes+len(iter.Key()) > MaxRedisFenceGCBatchBytes/2 {
			page.Cursor = bytes.Clone(iter.Key())
			return page, nil
		}
		candidate, err := s.redisFenceCandidate(iter, after, through, physical)
		if err != nil {
			return RedisFenceGCPage{}, err
		}
		if candidate.Key != nil {
			keyBytes += len(candidate.Key)
			page.Candidates = append(page.Candidates, candidate)
		}
	}
	return page, errors.WithStack(iter.Error())
}

func firstMaintenanceCursor(iter *pebble.Iterator, cursor []byte) bool {
	if len(cursor) == 0 {
		return iter.First()
	}
	return iter.SeekGE(cursor)
}

func redisFenceGCBoundedCursor(rawKey []byte) []byte {
	const maxCursorBytes = MaxRedisFenceGCBatchBytes / 2
	if len(rawKey) <= maxCursorBytes {
		return bytes.Clone(rawKey)
	}
	// Oversize keys can't be encoded in a bounded proposal. Leave this
	// prefix for a later maintenance implementation and keep scanning.
	return keyUpperBound(rawKey[:maxCursorBytes])
}

func (s *pebbleStore) redisFenceCandidate(iter *pebble.Iterator, after, through uint64, physical bool) (RedisFenceRetirement, error) {
	key, version := s.keys.decode(iter.Key())
	if !IsRedisFenceKey(key) || version <= after || version > through {
		return RedisFenceRetirement{}, nil
	}
	raw, err := iter.ValueAndErr()
	if err != nil {
		return RedisFenceRetirement{}, errors.WithStack(err)
	}
	value, err := decodeValueView(raw)
	if err != nil {
		return RedisFenceRetirement{}, err
	}
	eligible, err := s.redisFenceValueMatches(iter.Key(), value, physical)
	if err != nil || !eligible {
		return RedisFenceRetirement{}, err
	}
	return RedisFenceRetirement{Key: bytes.Clone(key), CommitTS: version}, nil
}

func (s *pebbleStore) redisFenceValueMatches(key []byte, value storedValue, physical bool) (bool, error) {
	if value.ExpireAt != 0 || value.Tombstone != physical {
		return false, nil
	}
	plain, err := s.decryptForKey(key, value, value.Value)
	if err != nil {
		return false, err
	}
	if physical {
		return bytes.Equal(plain, []byte(redisFenceGCTombstoneValue)), nil
	}
	return bytes.Equal(plain, []byte(RedisFenceValue)), nil
}

// ReclaimRedisFenceGC removes histories with a replicated GC tombstone after
// the replica's own retention floor passes it. The effect is local and does
// not affect replicated scan progress or the virtual OCC floor.
func (s *pebbleStore) ReclaimRedisFenceGC(ctx context.Context, candidates []RedisFenceRetirement) error {
	if err := validateRedisFenceGCBatch(RedisFenceGCBatch{Candidates: candidates}); err != nil {
		return err
	}
	if s.raftEntryScopeFrom(ctx) != nil {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	return s.ReclaimRedisFenceGCAfterOpen(ctx, candidates)
}

// StageInheritedRedisFenceFloor installs the source group's conservative
// timestamp witness before the target publishes readiness. It survives
// promotion, rollback of an unpublished route, and later migration cleanup.
func (s *pebbleStore) StageInheritedRedisFenceFloor(ctx context.Context, floor uint64) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if floor == 0 || floor == math.MaxUint64 {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	progress, err := s.RedisFenceGCProgress(ctx)
	if err != nil || floor <= progress.ReadFloor {
		return err
	}
	// The fast path in OCC assumes LastCommitTS bounds conflict evidence.
	scope.observe(floor, true)
	progress.ReadFloor = floor
	return s.StageRaftControlMetadata(ctx, []byte(redisFenceGCMetadataSuffix), encodeRedisFenceGCProgress(progress))
}

func (s *pebbleStore) ReclaimRedisFenceGCAfterOpen(ctx context.Context, candidates []RedisFenceRetirement) (err error) {
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return err
	}

	progress, err := s.redisFenceGCProgressWith(s.db)
	if err != nil || progress.ReadFloor == 0 {
		return err
	}
	_, retainedTS := s.compactionWatermarks()
	return s.reclaimRedisFenceCandidatesLocked(ctx, candidates, min(retainedTS, progress.ReadFloor))
}

func (s *pebbleStore) reclaimRedisFenceCandidatesLocked(ctx context.Context, candidates []RedisFenceRetirement, floor uint64) (err error) {
	batch := s.db.NewBatch()
	defer func() { err = errors.Join(err, errors.WithStack(batch.Close())) }()
	for _, candidate := range candidates {
		if candidate.CommitTS > floor {
			continue
		}
		if _, err := s.addRetiredInternalRecordHistoryDeletes(ctx, batch, InternalRecordTombstone(candidate), internalRecordRedisFence); err != nil {
			return err
		}
	}
	if batch.Empty() {
		return nil
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}
