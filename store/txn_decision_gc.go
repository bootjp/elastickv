package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const txnDecisionCommitPrefix = "!txn|cmt|"
const txnDecisionRollbackPrefix = "!txn|rb|"

const txnDecisionGCMetadata = "txn-decision-gc/v1"
const txnDecisionGCTombstone = "\x00elastickv:txn-decision-retired:v1"
const MaxTxnDecisionGCKeys = 64
const MaxTxnDecisionGCBytes = 64 << 10

// Leave room for base64 expansion, two full cursors, and JSON metadata
// within the Raft command's 256 KiB limit.
const txnDecisionGCCandidateBytes = 48 << 10

var ErrTxnDecisionRetired = errors.New("transaction decision history has retired")

type TxnDecisionGCState struct {
	Groups       []uint64
	Floor        uint64
	Previous     uint64
	DrainCursor  []byte
	DrainStage   uint8
	DrainedIndex uint64
	RetiredIndex uint64
	Cursor       []byte // Replicated sweep position, including legacy physical cursors.
	Done         bool
}

func (s TxnDecisionGCState) RetiredThrough() uint64 {
	if s.RetiredIndex != 0 {
		return s.Floor
	}
	return s.Previous
}

type TxnDecisionGCReader interface {
	TxnDecisionGCState(context.Context) (TxnDecisionGCState, error)
}

func (s *pebbleStore) TxnDecisionGCState(ctx context.Context) (TxnDecisionGCState, error) {
	raw, err := s.ReadRaftControlMetadata(ctx, []byte(txnDecisionGCMetadata))
	if errors.Is(err, ErrKeyNotFound) {
		return TxnDecisionGCState{}, nil
	}
	if err != nil {
		return TxnDecisionGCState{}, err
	}
	return decodeTxnDecisionGCState(raw)
}

func decodeTxnDecisionGCState(raw []byte) (state TxnDecisionGCState, err error) {
	err = json.Unmarshal(raw, &state)
	return state, errors.WithStack(err)
}

func (s *pebbleStore) StageTxnDecisionGCState(ctx context.Context, state TxnDecisionGCState) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.controlOnly || scope.appliedIndex == 0 {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return errors.WithStack(err)
	}
	return s.StageRaftControlMetadata(ctx, []byte(txnDecisionGCMetadata), raw)
}

func txnDecisionKeyParts(key []byte) (start uint64, commit, valid bool) {
	var rest []byte
	switch {
	case bytes.HasPrefix(key, []byte(txnDecisionCommitPrefix)):
		rest, commit = key[len(txnDecisionCommitPrefix):], true
	case bytes.HasPrefix(key, []byte(txnDecisionRollbackPrefix)):
		rest = key[len(txnDecisionRollbackPrefix):]
	}
	if len(rest) <= timestampSize {
		return 0, false, false
	}
	start = binary.BigEndian.Uint64(rest[len(rest)-timestampSize:])
	return start, commit, start != 0
}

func IsTxnDecisionGCCandidate(candidate InternalRecordTombstone, floor uint64) bool {
	start, _, valid := txnDecisionKeyParts(candidate.Key)
	return valid && start < candidate.CommitTS && candidate.CommitTS <= floor
}

// TxnDecisionHistoryReader checks the retirement boundary when a reader
// composes live and staged values without calling GetAt on the decision key.
type TxnDecisionHistoryReader interface {
	CheckTxnDecisionHistory(context.Context, []byte) error
}

func (s *pebbleStore) CheckTxnDecisionHistory(ctx context.Context, key []byte) error {
	start, _, valid := txnDecisionKeyParts(key)
	if !valid {
		return s.restoreErrorOr(nil)
	}
	state, err := s.TxnDecisionGCState(ctx)
	if err != nil {
		return err
	}
	if start <= state.RetiredThrough() {
		return errors.WithStack(ErrTxnDecisionRetired)
	}
	return nil
}

func (s *pebbleStore) txnDecisionReadError(ctx context.Context, key []byte, ts uint64, original error) error {
	if errors.Is(original, ErrKeyNotFound) || (original == nil && ts == math.MaxUint64) {
		if err := s.CheckTxnDecisionHistory(ctx, key); err != nil {
			return err
		}
	}
	return original
}

type TxnDecisionGCPage struct {
	Candidates []InternalRecordTombstone
	Cursor     []byte
}

func (s *pebbleStore) PlanTxnDecisionGC(ctx context.Context, cursor []byte, floor uint64, physical bool) (page TxnDecisionGCPage, err error) {
	if err := s.lockOpenDB(); err != nil {
		return TxnDecisionGCPage{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return page, err
	}
	// Until activation, a v1 leader may run the legacy planner. Local
	// reclamation always uses a separate, physical cursor.
	if !physical && s.usesLogicalMVCCRules() {
		return s.planLogicalTxnDecisionSweep(ctx, cursor, floor)
	}
	prefix := []byte(txnDecisionCommitPrefix)
	if bytes.HasPrefix(cursor, s.keys.prefixStart([]byte(txnDecisionRollbackPrefix))) {
		prefix = []byte(txnDecisionRollbackPrefix)
	}
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: s.keys.prefixStart(prefix), UpperBound: keyUpperBound(s.keys.prefixStart(prefix))})
	if err != nil {
		return page, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	page, err = s.scanTxnDecisionGC(ctx, iter, cursor, floor, physical)
	if len(page.Cursor) == 0 && bytes.Equal(prefix, []byte(txnDecisionCommitPrefix)) {
		page.Cursor = s.keys.prefixStart([]byte(txnDecisionRollbackPrefix))
	}
	return page, err
}

func (s *pebbleStore) scanTxnDecisionGC(ctx context.Context, iter *pebble.Iterator, cursor []byte, floor uint64, physical bool) (page TxnDecisionGCPage, err error) {
	budget := txnDecisionGCCandidateBytes
	for scanned, ok := 0, firstMaintenanceCursor(iter, cursor); ok; scanned, ok = scanned+1, iter.Next() {
		if err := ctx.Err(); err != nil {
			return page, errors.WithStack(err)
		}
		if scanned == redisFenceGCScanLimit || len(page.Candidates) == MaxTxnDecisionGCKeys {
			page.Cursor = redisFenceGCBoundedCursor(iter.Key())
			return page, nil
		}
		candidate, err := s.txnDecisionCandidate(iter, floor, physical)
		if err != nil {
			return page, err
		}
		if len(candidate.Key) == 0 || len(candidate.Key) > MaxTxnDecisionGCBytes/2 {
			continue
		}
		if len(candidate.Key) > budget {
			page.Cursor = bytes.Clone(iter.Key())
			return page, nil
		}
		budget -= len(candidate.Key)
		page.Candidates = append(page.Candidates, candidate)
	}
	return page, errors.WithStack(iter.Error())
}

func (s *pebbleStore) txnDecisionCandidate(iter *pebble.Iterator, floor uint64, physical bool) (InternalRecordTombstone, error) {
	key, version := s.keys.decode(iter.Key())
	candidate := InternalRecordTombstone{Key: key, CommitTS: version}
	if !IsTxnDecisionGCCandidate(candidate, floor) {
		return InternalRecordTombstone{}, nil
	}
	ok, err := s.matchesTxnDecisionRecord(iter, version, physical)
	if err != nil || !ok {
		return InternalRecordTombstone{}, err
	}
	candidate.Key = bytes.Clone(key)
	return candidate, nil
}

func (s *pebbleStore) matchesTxnDecisionRecord(iter *pebble.Iterator, version uint64, physical bool) (bool, error) {
	raw, err := iter.ValueAndErr()
	if err != nil {
		return false, errors.WithStack(err)
	}
	value, err := decodeValueView(raw)
	if err != nil || value.Tombstone != physical || value.ExpireAt != 0 {
		return false, err
	}
	plain, err := s.decryptForKey(iter.Key(), value, value.Value)
	if err != nil {
		return false, err
	}
	key, _ := s.keys.decode(iter.Key())
	return validTxnDecisionValue(key, plain, version, physical), nil
}

func validTxnDecisionValue(key, value []byte, version uint64, physical bool) bool {
	if physical {
		return bytes.Equal(value, []byte(txnDecisionGCTombstone))
	}
	_, commit, _ := txnDecisionKeyParts(key)
	if commit {
		return len(value) == 1+timestampSize && value[0] == 1 && binary.BigEndian.Uint64(value[1:]) == version
	}
	return len(value) == 1 && value[0] == 1
}

func (s *pebbleStore) StageTxnDecisionGCTombstones(ctx context.Context, candidates []InternalRecordTombstone) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.controlOnly || scope.appliedIndex == 0 {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if err := s.lockOpenDB(); err != nil {
		return scope.fail(err)
	}
	defer s.dbMu.RUnlock()
	if err := scope.beginDataOperation(); err != nil {
		return err
	}
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return err
	}
	for _, candidate := range candidates {
		if err := s.stageTxnDecisionGCTombstone(ctx, scope.batch, candidate); err != nil {
			return scope.fail(err)
		}
	}
	return nil
}

func (s *pebbleStore) stageTxnDecisionGCTombstone(ctx context.Context, batch *pebble.Batch, candidate InternalRecordTombstone) (err error) {
	iter, err := batch.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.versionStart(candidate.Key), UpperBound: s.keys.versionEnd(candidate.Key),
	})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	iter.First()
	version, found, err := s.keys.seekInternalRecordVersion(ctx, iter, candidate.Key)
	if err != nil || !found || version != candidate.CommitTS {
		return err
	}
	ok, err := s.matchesTxnDecisionRecord(iter, version, false)
	if err != nil || !ok {
		return err
	}
	tombstone := encodeValue([]byte(txnDecisionGCTombstone), true, 0, encStateCleartext)
	return errors.WithStack(batch.Set(iter.Key(), tombstone, nil))
}

type TxnDecisionGCReclaimResult struct {
	// ResumeCursor is the inclusive physical scan cursor for a deferred key.
	ResumeCursor []byte
	// Oversized counts keys whose histories exceed an empty batch's budget.
	Oversized int
}

// ReclaimTxnDecisionGC removes whole histories only if the exact retirement
// tombstone is still latest and its version is below local MVCC retention.
// verify runs immediately before the physical commit. It must only read
// nonblocking Raft state, as the store apply lock is held.
func (s *pebbleStore) ReclaimTxnDecisionGC(ctx context.Context, candidates []InternalRecordTombstone, verify func() error) (result TxnDecisionGCReclaimResult, err error) {
	if len(candidates) > MaxTxnDecisionGCKeys || s.raftEntryScopeFrom(ctx) != nil {
		return result, errors.New("store: invalid transaction decision reclaim batch")
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return TxnDecisionGCReclaimResult{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return TxnDecisionGCReclaimResult{}, err
	}
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return result, err
	}

	batch := s.db.NewBatch()
	defer func() { err = errors.Join(err, errors.WithStack(batch.Close())) }()
	result, err = s.stageTxnDecisionGCReclaim(ctx, batch, candidates)
	if err != nil || batch.Empty() {
		return result, err
	}
	if verify != nil {
		if err := verify(); err != nil {
			return result, errors.WithStack(err)
		}
	}
	return result, errors.WithStack(batch.Commit(pebble.Sync))
}

func (s *pebbleStore) stageTxnDecisionGCReclaim(ctx context.Context, batch *pebble.Batch, candidates []InternalRecordTombstone) (result TxnDecisionGCReclaimResult, err error) {
	_, retained := s.compactionWatermarks()
	for _, candidate := range candidates {
		if !IsTxnDecisionGCCandidate(candidate, retained) {
			continue
		}
		status, err := s.addRetiredInternalRecordHistoryDeletes(ctx, batch, candidate, internalRecordTxnDecision)
		if err != nil {
			return result, err
		}
		if status == internalRecordHistoryOversized {
			result.Oversized++
		}
		if status == internalRecordHistoryDeferred {
			result.ResumeCursor = s.keys.point(candidate.Key, candidate.CommitTS)
			break
		}
	}
	return result, nil
}
