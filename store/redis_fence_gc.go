package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"time"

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
	s.dbMu.RLock()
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

type redisFenceGCOriginalCandidateKey struct{}

// WithRedisFenceGCOriginalCandidate preserves the proposed singleton across
// ownership filtering so a rejected large key cannot pin later owned keys.
func WithRedisFenceGCOriginalCandidate(ctx context.Context, key []byte) context.Context {
	return context.WithValue(ctx, redisFenceGCOriginalCandidateKey{}, bytes.Clone(key))
}

// StageRedisFenceGC requires a Raft entry scope. The caller owns the proof
// that these namespaces contain Redis fences, that old raw readers are
// excluded, and that the group cannot migrate the data without its floor.
func (s *pebbleStore) StageRedisFenceGC(ctx context.Context, cmd RedisFenceGCBatch) (RedisFenceGCProgress, error) {
	scope, err := s.beginFenceGC(ctx)
	if err != nil {
		return RedisFenceGCProgress{}, err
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
	s.rememberRedisFenceLargeAttempt(ctx, cmd)
	return progress, nil
}

func (s *pebbleStore) rememberRedisFenceLargeAttempt(ctx context.Context, cmd RedisFenceGCBatch) {
	var key []byte
	if original, ok := ctx.Value(redisFenceGCOriginalCandidateKey{}).([]byte); ok {
		key = original
	} else if len(cmd.Candidates) == 1 {
		key = cmd.Candidates[0].Key
	}
	if len(cmd.NextCursor) != 0 || len(key) <= MaxRedisFenceGCBatchBytes-(1+sha256.Size) {
		return
	}
	// A singleton may fill the proposal. Remember each attempted key so a
	// no-op rewrite cannot pin a later fence. The next full pass retries it.
	s.redisFenceCursorMu.Lock()
	defer s.redisFenceCursorMu.Unlock()
	if s.redisFenceLargeAttempts == nil {
		s.redisFenceLargeAttempts = make(map[[32]byte]struct{})
	}
	s.redisFenceLargeAttempts[sha256.Sum256(key)] = struct{}{}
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
		deleted, err := s.stageRetiredRedisFence(ctx, scope, candidate, []byte(redisFenceGCTombstoneValue))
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

func (s *pebbleStore) stageRetiredRedisFence(ctx context.Context, scope *raftEntryScope,
	candidate RedisFenceRetirement, retiredValue []byte,
) (deleted bool, err error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return false, err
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
	return s.stageRedisFenceTombstone(scope.batch, iter, retiredValue)
}

func (s *pebbleStore) stageRedisFenceTombstone(batch *pebble.Batch, iter *pebble.Iterator, retiredValue []byte) (bool, error) {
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
	return writeRedisFenceGCTombstone(batch, iter.Key(), retiredValue)
}

func writeRedisFenceGCTombstone(batch *pebble.Batch, key, retiredValue []byte) (bool, error) {
	// Replacing the observed internal version with a tombstone retains the
	// read/write conflict witness at the exact old timestamp. A separate
	// local compaction may subsequently remove it after the floor is visible.
	tombstone := encodeValue(retiredValue, true, 0, encStateCleartext)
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

// RedisFenceGCPage is a read-only plan. New cursors name the first key/version
// not yet visited, directly or through a local oversized-key token. Older
// physical cursors remain readable.
type RedisFenceGCPage struct {
	Candidates []RedisFenceRetirement
	Cursor     []byte
}

const redisFenceGCScanLimit = 512
const redisFenceGCScanPrefix = "!redis|txn-wide-"
const redisFenceGCLogicalCursor = 0x02
const redisFenceGCOpaqueCursor = 0x03
const redisFenceGCExclusiveCursor = 0x04
const redisFenceGCMaxLogicalKeyBytes = MaxRedisFenceGCBatchBytes
const redisFenceGCScanByteLimit = 4 << 20
const redisFenceGCScanTimeLimit = 100 * time.Millisecond
const redisFenceGCCursorCacheLimit = 8
const redisFenceGCDeadlineReserve = 250 * time.Millisecond

const (
	redisFenceGCLogicalMode = iota
	redisFenceGCPhysicalMode
)

type redisFenceGCCursorState struct {
	key  []byte
	db   *pebble.DB
	keys pebbleKeyFormat
}

func (s *pebbleStore) PlanRedisFenceGC(ctx context.Context, cursor []byte, physical bool) (RedisFenceGCPage, error) {
	s.dbMu.RLock()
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
	return s.scanRedisFenceGCWithStart(ctx, cursor, after, through, physical, time.Now())
}

func (s *pebbleStore) scanRedisFenceGCWithStart(ctx context.Context, cursor []byte, after, through uint64,
	physical bool, scanStarted time.Time,
) (RedisFenceGCPage, error) {
	return s.scanRedisFenceGCPage(ctx, cursor, physical, scanStarted, func(iter *pebble.Iterator) (RedisFenceRetirement, error) {
		return s.redisFenceCandidate(iter, after, through, physical)
	})
}

func (s *pebbleStore) scanRedisFenceGCPage(ctx context.Context, cursor []byte, physical bool,
	scanStarted time.Time, selectCandidate func(*pebble.Iterator) (RedisFenceRetirement, error),
) (page RedisFenceGCPage, err error) {
	seek, err := s.redisFenceGCSeekCursor(cursor, physical)
	if err != nil {
		return page, err
	}
	prefix := []byte(redisFenceGCScanPrefix)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: s.keys.prefixStart(prefix), UpperBound: keyUpperBound(s.keys.prefixStart(prefix))})
	if err != nil {
		return page, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, errors.WithStack(iter.Close())) }()
	keyBytes, scannedBytes := 0, 0
	for scanned, ok := 0, firstMaintenanceCursor(iter, seek); ok; scanned, ok = scanned+1, iter.Next() {
		if err := ctx.Err(); err != nil {
			return RedisFenceGCPage{}, errors.WithStack(err)
		}
		if redisFenceGCScanBudgetExceeded(ctx, scanStarted, scanned, scannedBytes, len(iter.Key())) {
			page.Cursor = s.redisFenceGCCursor(iter.Key(), keyBytes, physical, false)
			return page, nil
		}
		scannedBytes += len(iter.Key())
		full, err := s.scanRedisFenceGCRow(iter, physical, &page, &keyBytes, selectCandidate)
		if err != nil {
			return RedisFenceGCPage{}, err
		}
		if full {
			return page, nil
		}
		// Checkpoint a completed row before Next, which may itself block.
		if redisFenceGCScanBudgetExceeded(ctx, scanStarted, scanned+1, scannedBytes, 0) {
			page.Cursor = s.redisFenceGCCursor(iter.Key(), keyBytes, physical, true)
			return page, nil
		}
	}
	if err := iter.Error(); err != nil {
		return page, errors.WithStack(err)
	}
	s.finishRedisFenceGCSweep(physical)
	return page, nil
}

func (s *pebbleStore) finishRedisFenceGCSweep(physical bool) {
	if physical {
		return
	}
	s.redisFenceCursorMu.Lock()
	clear(s.redisFenceLargeAttempts)
	s.redisFenceCursorMu.Unlock()
}

func (s *pebbleStore) scanRedisFenceGCRow(iter *pebble.Iterator, physical bool,
	page *RedisFenceGCPage, keyBytes *int, selectCandidate func(*pebble.Iterator) (RedisFenceRetirement, error),
) (bool, error) {
	logicalKey, _ := s.keys.decode(iter.Key())
	if !redisFenceGCCursorKey(logicalKey) {
		// Keys larger than a proposal cannot be retired by this sweep.
		return false, nil
	}
	if redisFenceGCPageFull(*page, *keyBytes, len(logicalKey)) {
		page.Cursor = s.redisFenceGCCursor(iter.Key(), *keyBytes, physical, false)
		return true, nil
	}
	candidate, err := selectCandidate(iter)
	if err != nil {
		return false, err
	}
	if candidate.Key != nil {
		*keyBytes += len(candidate.Key)
		page.Candidates = append(page.Candidates, candidate)
	}
	return false, nil
}

func redisFenceGCPageFull(page RedisFenceGCPage, keyBytes, nextKeyBytes int) bool {
	if len(page.Candidates) >= MaxRedisFenceGCCandidates {
		return true
	}
	if len(page.Candidates) == 0 {
		return nextKeyBytes > MaxRedisFenceGCBatchBytes
	}
	return keyBytes+nextKeyBytes > MaxRedisFenceGCBatchBytes-(1+sha256.Size)
}

func redisFenceGCScanBudgetExceeded(ctx context.Context, started time.Time, scanned, scannedBytes, nextBytes int) bool {
	if scanned == 0 {
		return false
	}
	deadline, haveDeadline := ctx.Deadline()
	return scanned >= redisFenceGCScanLimit || scannedBytes+nextBytes > redisFenceGCScanByteLimit ||
		time.Since(started) >= redisFenceGCScanTimeLimit ||
		(haveDeadline && time.Until(deadline) <= redisFenceGCDeadlineReserve)
}

func redisFenceGCCursorKey(key []byte) bool {
	return bytes.HasPrefix(key, []byte(redisFenceGCScanPrefix)) && len(key) <= redisFenceGCMaxLogicalKeyBytes
}

func redisFenceGCMode(physical bool) int {
	if physical {
		return redisFenceGCPhysicalMode
	}
	return redisFenceGCLogicalMode
}

func (s *pebbleStore) redisFenceGCSeekCursor(cursor []byte, physical bool) ([]byte, error) {
	if len(cursor) == 0 {
		return cursor, nil
	}
	if physical {
		// The physical cursor is local to this worker; it is not stored in
		// Raft and has no proposal size limit.
		return cursor, nil
	}
	if cursor[0] == redisFenceGCOpaqueCursor || cursor[0] == redisFenceGCExclusiveCursor {
		return s.redisFenceGCSeekOpaqueCursor(cursor, physical)
	}
	if cursor[0] != redisFenceGCLogicalCursor {
		return cursor, nil
	}
	if len(cursor) < 1+timestampSize || !redisFenceGCCursorKey(cursor[1:len(cursor)-timestampSize]) {
		return nil, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	key := cursor[1 : len(cursor)-timestampSize]
	version := binary.BigEndian.Uint64(cursor[len(cursor)-timestampSize:])
	return s.keys.point(key, version), nil
}

func (s *pebbleStore) redisFenceGCSeekOpaqueCursor(cursor []byte, physical bool) ([]byte, error) {
	if len(cursor) != 1+sha256.Size {
		return nil, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	var digest [sha256.Size]byte
	copy(digest[:], cursor[1:])
	s.redisFenceCursorMu.Lock()
	state, ok := s.redisFenceCursors[redisFenceGCMode(physical)][digest]
	s.redisFenceCursorMu.Unlock()
	if !ok || state.db != s.db || state.keys != s.keys {
		// A new leader or FSM generation restarts its sweep safely.
		return nil, nil
	}
	if cursor[0] == redisFenceGCExclusiveCursor {
		return append(bytes.Clone(state.key), 0), nil
	}
	return bytes.Clone(state.key), nil
}

func (s *pebbleStore) redisFenceGCCursor(rawKey []byte, candidateBytes int, physical, exclusive bool) []byte {
	if physical {
		if exclusive {
			return append(bytes.Clone(rawKey), 0)
		}
		return bytes.Clone(rawKey)
	}
	key, version := s.keys.decode(rawKey)
	if !exclusive && redisFenceGCCursorKey(key) && candidateBytes+1+len(key)+timestampSize <= MaxRedisFenceGCBatchBytes {
		cursor := append([]byte{redisFenceGCLogicalCursor}, key...)
		return binary.BigEndian.AppendUint64(cursor, version)
	}
	if candidateBytes+1+sha256.Size > MaxRedisFenceGCBatchBytes {
		// This page has a valid large candidate but cannot carry a cursor.
		// After retirement, restarting the sweep can pass it.
		return nil
	}
	digest := sha256.Sum256(rawKey)
	s.redisFenceCursorMu.Lock()
	cursors := &s.redisFenceCursors[redisFenceGCMode(physical)]
	if len(*cursors) >= redisFenceGCCursorCacheLimit {
		clear(*cursors)
	}
	if *cursors == nil {
		*cursors = make(map[[32]byte]redisFenceGCCursorState)
	}
	(*cursors)[digest] = redisFenceGCCursorState{key: bytes.Clone(rawKey), db: s.db, keys: s.keys}
	s.redisFenceCursorMu.Unlock()
	tag := byte(redisFenceGCOpaqueCursor)
	if exclusive {
		tag = redisFenceGCExclusiveCursor
	}
	return append([]byte{tag}, digest[:]...)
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
	// Logically oversized keys cannot fit the proposal. Skip their physical
	// prefix while keeping the cursor bounded for the next page.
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
	if s.skipAttemptedLargeRedisFence(key, physical) {
		return RedisFenceRetirement{}, nil
	}
	return RedisFenceRetirement{Key: bytes.Clone(key), CommitTS: version}, nil
}

func (s *pebbleStore) skipAttemptedLargeRedisFence(key []byte, physical bool) bool {
	return !physical && len(key) > MaxRedisFenceGCBatchBytes-(1+sha256.Size) && s.redisFenceLargeAttempted(key)
}

func (s *pebbleStore) redisFenceLargeAttempted(key []byte) bool {
	s.redisFenceCursorMu.Lock()
	defer s.redisFenceCursorMu.Unlock()
	_, attempted := s.redisFenceLargeAttempts[sha256.Sum256(key)]
	return attempted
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
func (s *pebbleStore) ReclaimRedisFenceGC(ctx context.Context, candidates []RedisFenceRetirement) (err error) {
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
	s.dbMu.RLock()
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
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := scope.beginDataOperation(); err != nil {
		return err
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
	batch := s.db.NewBatch()
	defer func() { err = errors.Join(err, errors.WithStack(batch.Close())) }()
	for _, candidate := range candidates {
		if candidate.CommitTS > min(retainedTS, progress.ReadFloor) {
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
