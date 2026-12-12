package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const MaxLegacyRedisFenceBatch = 16
const MaxLegacyRedisFenceKeyBytes = 4096
const legacyRedisFenceMaxProtectionRows = 4096

var errLegacyRedisFenceProtectionLimit = errors.New("legacy Redis fence protection scan limit reached")

type LegacyRedisFenceVerdict int32

const (
	LegacyRedisFenceUnknown LegacyRedisFenceVerdict = iota
	LegacyRedisFenceEligible
	LegacyRedisFenceProtected
	LegacyRedisFenceUpdated
	LegacyRedisFenceAbsent
)

type LegacyRedisFenceObservation struct {
	Verdict  LegacyRedisFenceVerdict
	CommitTS uint64
}

// LegacyRedisFenceBatch advances through one immutable dry-run plan.
// Its cursor counts eligible plan entries, independent of candidate file lines.
type LegacyRedisFenceBatch struct {
	PlanID              [32]byte
	Digest              [32]byte
	Start               uint64
	End                 uint64
	CaptureAppliedIndex uint64
	BackupWriteFloor    uint64
	CaptureThrough      uint64
	RetainedThrough     uint64
	ProtectionIndex     uint64
	EligibleMask        uint16
	Candidates          []RedisFenceRetirement
}

type LegacyRedisFenceReceipt struct {
	Next    uint64
	Digest  [32]byte
	Retired uint64
	Skipped uint64
}

func (b LegacyRedisFenceBatch) ValidCursor() bool {
	return b.PlanID != [32]byte{} && b.Digest != [32]byte{} && b.End > b.Start && b.End-b.Start <= MaxLegacyRedisFenceBatch &&
		uint64(len(b.Candidates)) == b.End-b.Start
}

// ProtectionMatchesApplyIndex ties the observations to the same replicated
// logical state immediately before this entry.
func (b LegacyRedisFenceBatch) ProtectionMatchesApplyIndex(index uint64) bool {
	return index > 1 && b.ProtectionIndex == index-1
}

func legacyRedisFenceReceiptKey(plan [32]byte) []byte {
	return []byte("redis-fence-gc/legacy-receipt/" + hex.EncodeToString(plan[:]))
}

func (s *pebbleStore) LegacyRedisFenceReceipt(ctx context.Context, plan [32]byte) (LegacyRedisFenceReceipt, error) {
	var receipt LegacyRedisFenceReceipt
	data, err := s.ReadRaftControlMetadata(ctx, legacyRedisFenceReceiptKey(plan))
	if errors.Is(err, ErrKeyNotFound) {
		return receipt, nil
	}
	if err != nil {
		return receipt, err
	}
	if err := json.Unmarshal(data, &receipt); err != nil {
		return LegacyRedisFenceReceipt{}, errors.Wrap(err, "decode legacy Redis fence receipt")
	}
	return receipt, nil
}

func (s *pebbleStore) InspectLegacyRedisFence(ctx context.Context, candidate RedisFenceRetirement,
	captureThrough, retainedThrough uint64,
) (obs LegacyRedisFenceObservation, err error) {
	if len(legacyRedisFenceUserKey(candidate.Key)) == 0 {
		return obs, nil
	}
	if err := s.lockOpenDB(); err != nil {
		return obs, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		var dbRecoveryZero0 LegacyRedisFenceObservation
		return dbRecoveryZero0, err
	}
	var reader pebble.Reader
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		reader = scope.batch
	} else {
		// The fence version and all protection checks must see one view.
		snapshot := s.db.NewSnapshot()
		defer func() { err = errors.Join(err, snapshot.Close()) }()
		reader = snapshot
	}
	return s.inspectLegacyRedisFence(ctx, reader, candidate, captureThrough, retainedThrough)
}

// LegacyRedisFenceEligibilityAt observes candidate protection outside Raft
// apply. The caller fences the snapshot with the engine's applied index.
func (s *pebbleStore) LegacyRedisFenceEligibilityAt(ctx context.Context, index uint64,
	b LegacyRedisFenceBatch,
) (_ uint16, err error) {
	if index == 0 || !b.ValidCursor() {
		return 0, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	if err := s.lockOpenDB(); err != nil {
		return 0, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return 0, err
	}
	snapshot := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	durable, err := readPebbleUint64(snapshot, s.keys.meta(metaAppliedIndexBytes))
	if err != nil {
		return 0, err
	}
	// Entries that change no persisted state need not advance this index.
	// A snapshot with a later mutation is unsuitable for the proof.
	if durable == 0 || durable > index {
		return 0, errors.Wrap(ErrInvalidRedisFenceGCBatch, "snapshot does not match the observed Raft state")
	}
	return s.legacyRedisFenceEligibilityMask(ctx, snapshot, b)
}

func (s *pebbleStore) legacyRedisFenceEligibilityMask(ctx context.Context, snapshot *pebble.Snapshot, b LegacyRedisFenceBatch) (uint16, error) {
	var mask uint16
	for i, candidate := range b.Candidates {
		obs, err := s.inspectLegacyRedisFence(ctx, snapshot, candidate, b.CaptureThrough, b.RetainedThrough)
		if err != nil {
			return 0, err
		}
		if obs.Verdict == LegacyRedisFenceEligible {
			mask |= 1 << i
		}
	}
	return mask, nil
}

func legacyRedisFenceUserKey(key []byte) []byte {
	if len(key) > MaxLegacyRedisFenceKeyBytes {
		return nil
	}
	for _, prefix := range RedisFencePrefixes() {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return key[len(prefix):]
		}
	}
	return nil
}

func (s *pebbleStore) inspectLegacyRedisFence(ctx context.Context, reader pebble.Reader,
	candidate RedisFenceRetirement, captureThrough, retainedThrough uint64,
) (obs LegacyRedisFenceObservation, err error) {
	userKey := legacyRedisFenceUserKey(candidate.Key)
	if len(userKey) == 0 {
		return obs, nil
	}
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(candidate.Key), UpperBound: s.keys.versionEnd(candidate.Key),
	})
	if err != nil {
		return obs, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	obs, err = s.inspectLegacyRedisFenceVersion(ctx, iter, candidate, captureThrough, retainedThrough)
	if err != nil || obs.Verdict != LegacyRedisFenceEligible {
		return obs, err
	}
	protected, err := s.legacyRedisLogicalKeyProtected(ctx, reader, userKey)
	switch {
	case errors.Is(err, errLegacyRedisFenceProtectionLimit):
		obs.Verdict = LegacyRedisFenceUnknown
		return obs, nil
	case err != nil:
		obs.Verdict = LegacyRedisFenceUnknown
		return obs, err
	case protected:
		obs.Verdict = LegacyRedisFenceProtected
	}
	return obs, nil
}

func (s *pebbleStore) inspectLegacyRedisFenceVersion(ctx context.Context, iter *pebble.Iterator,
	candidate RedisFenceRetirement, captureThrough, retainedThrough uint64,
) (LegacyRedisFenceObservation, error) {
	iter.First()
	version, found, err := s.keys.seekInternalRecordVersion(ctx, iter, candidate.Key)
	if err != nil {
		return LegacyRedisFenceObservation{}, err
	}
	if !found {
		return LegacyRedisFenceObservation{Verdict: LegacyRedisFenceAbsent}, nil
	}
	observation := LegacyRedisFenceObservation{CommitTS: version}
	if legacyRedisFenceVersionChanged(candidate.CommitTS, captureThrough, version) {
		observation.Verdict = LegacyRedisFenceUpdated
		return observation, nil
	}
	eligibleVersion := candidate.CommitTS != 0 && captureThrough != 0 && version <= retainedThrough
	raw, err := iter.ValueAndErr()
	if err != nil {
		return observation, errors.WithStack(err)
	}
	observation.Verdict, err = s.checkLegacyRedisFenceValue(iter.Key(), raw, eligibleVersion)
	return observation, err
}

func legacyRedisFenceVersionChanged(expected, captureThrough, current uint64) bool {
	return (captureThrough != 0 && current > captureThrough) || (expected != 0 && current != expected)
}

func decodeLegacyRedisFenceValue(raw []byte) (storedValue, bool) {
	value, err := decodeValueView(raw)
	return value, err == nil
}

func (s *pebbleStore) checkLegacyRedisFenceValue(physicalKey, raw []byte, eligibleVersion bool) (LegacyRedisFenceVerdict, error) {
	value, valid := decodeLegacyRedisFenceValue(raw)
	if !valid {
		return LegacyRedisFenceUnknown, nil
	}
	plain, err := s.decryptForKey(physicalKey, value, value.Value)
	if err != nil {
		return LegacyRedisFenceUnknown, err
	}
	switch {
	case value.Tombstone:
		return LegacyRedisFenceAbsent, nil
	case !eligibleVersion || value.ExpireAt != 0 || len(plain) != 0:
		return LegacyRedisFenceUnknown, nil
	}
	return LegacyRedisFenceEligible, nil
}

// Check all supported Redis representations. Retain even an expired or
// empty collection if storage still contains a live metadata/member version.
// Evaluating latest non-tombstones without a wall clock gives the same
// answer on replicas with different amounts of obsolete MVCC history.
func (s *pebbleStore) legacyRedisLogicalKeyProtected(ctx context.Context, reader pebble.Reader, key []byte) (bool, error) {
	points := [][]byte{key, HashMetaKey(key), SetMetaKey(key), ZSetMetaKey(key), ListMetaKey(key), StreamMetaKey(key)}
	for _, prefix := range [...]string{"!redis|str|", "!redis|hll|", "!redis|hash|", "!redis|set|", "!redis|zset|", "!redis|stream|", "!redis|ttl|"} {
		points = append(points, append([]byte(prefix), key...))
	}
	for _, point := range points {
		present, err := s.legacyRedisPointProtected(ctx, reader, point)
		if present || err != nil {
			return present, err
		}
	}
	prefixes := [][]byte{
		HashFieldScanPrefix(key), HashMetaDeltaScanPrefix(key),
		SetMemberScanPrefix(key), SetMetaDeltaScanPrefix(key),
		ZSetMemberScanPrefix(key), ZSetScoreScanPrefix(key), ZSetMetaDeltaScanPrefix(key),
		StreamEntryScanPrefix(key), ListClaimScanPrefix(key), append([]byte(ListItemPrefix), key...),
	}
	prefixes = append(prefixes, ListMetaDeltaScanPrefixes(key)...)
	remaining := legacyRedisFenceMaxProtectionRows
	for _, prefix := range prefixes {
		present, err := s.legacyRedisPrefixProtected(ctx, reader, prefix, &remaining)
		if present || err != nil {
			return present, err
		}
	}
	return false, nil
}

func (s *pebbleStore) legacyRedisPointProtected(ctx context.Context, reader pebble.Reader, key []byte) (present bool, err error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(key), UpperBound: s.keys.versionEnd(key),
	})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	iter.First()
	_, found, err := s.keys.seekInternalRecordVersion(ctx, iter, key)
	if !found || err != nil {
		return false, err
	}
	return s.foundValueVisible(ctx, iter, 0)
}

func (s *pebbleStore) legacyRedisPrefixProtected(ctx context.Context, reader pebble.Reader, prefix []byte, remaining *int) (present bool, err error) {
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: s.keys.prefixStart(prefix), UpperBound: keyUpperBound(s.keys.prefixStart(prefix))})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	// The first row for each exact key is its latest version. Keep track of
	// keys already checked because histories for prefix-sharing keys can interleave.
	seen := make(map[string]struct{})
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		if *remaining == 0 {
			return false, errors.WithStack(errLegacyRedisFenceProtectionLimit)
		}
		*remaining -= 1
		if s.keys.isMeta(iter.Key()) {
			continue
		}
		key, _ := s.keys.decode(iter.Key())
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		if _, ok := seen[string(key)]; ok {
			continue
		}
		seen[string(key)] = struct{}{}
		present, err = s.foundValueVisible(ctx, iter, 0)
		if present || err != nil {
			return present, err
		}
	}
	return false, errors.WithStack(iter.Error())
}

// StageLegacyRedisFenceGC shares the normal GC tombstone and read floor. The
// plan cursor is independent of the background scanner and commits with them.
func (s *pebbleStore) StageLegacyRedisFenceGC(ctx context.Context, b LegacyRedisFenceBatch) (LegacyRedisFenceReceipt, error) {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return LegacyRedisFenceReceipt{}, errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := s.validateLegacyRedisFenceBatch(b, scope.appliedIndex); err != nil {
		return LegacyRedisFenceReceipt{}, err
	}
	receipt, err := s.LegacyRedisFenceReceipt(ctx, b.PlanID)
	if err != nil {
		return receipt, err
	}
	if receipt.Next == b.End && receipt.Digest == b.Digest {
		return receipt, nil
	}
	if receipt.Next != b.Start {
		return receipt, errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	retired, err := s.stageLegacyRedisFenceCandidates(ctx, scope, b)
	if err != nil {
		return receipt, err
	}
	receipt = LegacyRedisFenceReceipt{Next: b.End, Digest: b.Digest,
		Retired: receipt.Retired + retired, Skipped: receipt.Skipped + uint64(len(b.Candidates)) - retired}
	return receipt, s.stageLegacyRedisFenceReceipt(ctx, b.PlanID, receipt)
}

func (s *pebbleStore) stageLegacyRedisFenceReceipt(ctx context.Context, planID [32]byte, receipt LegacyRedisFenceReceipt) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	return s.StageRaftControlMetadata(ctx, legacyRedisFenceReceiptKey(planID), raw)
}

func (s *pebbleStore) stageLegacyRedisFenceCandidates(ctx context.Context, scope *raftEntryScope, b LegacyRedisFenceBatch) (uint64, error) {
	if err := s.checkMVCCHistoryUnheld(); err != nil {
		return 0, err
	}
	progress, err := s.RedisFenceGCProgress(ctx)
	if err != nil {
		return 0, err
	}
	var retired uint64
	for i, candidate := range b.Candidates {
		if b.EligibleMask&(1<<i) == 0 {
			continue
		}
		applied, err := s.stageLegacyRedisFence(scope, candidate)
		if err != nil {
			return 0, err
		}
		if applied {
			progress.ReadFloor = max(progress.ReadFloor, candidate.CommitTS)
			retired++
		}
	}
	if retired != 0 {
		progress.Retired += retired
		if err := s.StageRaftControlMetadata(ctx, []byte(redisFenceGCMetadataSuffix), encodeRedisFenceGCProgress(progress)); err != nil {
			return 0, err
		}
	}
	return retired, nil
}

func (s *pebbleStore) validateLegacyRedisFenceBatch(b LegacyRedisFenceBatch, index uint64) error {
	if !b.ValidCursor() || !b.ProtectionMatchesApplyIndex(index) || b.EligibleMask>>len(b.Candidates) != 0 ||
		!b.validTimeBounds(s.LastCommitTS()) {
		return errors.WithStack(ErrInvalidRedisFenceGCBatch)
	}
	for _, candidate := range b.Candidates {
		if len(legacyRedisFenceUserKey(candidate.Key)) == 0 || candidate.CommitTS == 0 ||
			candidate.CommitTS > min(b.CaptureThrough, b.RetainedThrough) {
			return errors.WithStack(ErrInvalidRedisFenceGCBatch)
		}
	}
	return nil
}

func (b LegacyRedisFenceBatch) validTimeBounds(lastCommitTS uint64) bool {
	return b.CaptureThrough != 0 && b.CaptureThrough <= lastCommitTS &&
		b.RetainedThrough != 0 && b.RetainedThrough <= lastCommitTS
}

func (s *pebbleStore) stageLegacyRedisFence(scope *raftEntryScope,
	candidate RedisFenceRetirement,
) (retired bool, err error) {
	if err := s.lockOpenDB(); err != nil {
		return false, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		var dbRecoveryZero0 bool
		return dbRecoveryZero0, err
	}
	// The predecessor proof establishes that this version is still latest.
	// Recheck the exact physical record through the indexed batch so a prior
	// occurrence of the same candidate in this entry sees its tombstone.
	physicalKey := s.keys.point(candidate.Key, candidate.CommitTS)
	raw, closer, err := scope.batch.Get(physicalKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, closer.Close()) }()
	verdict, err := s.checkLegacyRedisFenceValue(physicalKey, raw, true)
	if err != nil || verdict != LegacyRedisFenceEligible {
		return false, err
	}
	return s.writeRedisFenceGCTombstone(scope.batch, physicalKey)
}
