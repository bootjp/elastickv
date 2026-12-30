package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var (
	ErrMVCCHistoryRangeFence = errors.New("MVCC history reclamation fences this range")
	ErrMVCCReclaimedVersion  = errors.New("MVCC version is at or below the reclaimed history boundary")
)

var mvccHistoryReclamationKey = []byte(RaftControlReceiptKeyPrefix + "mvcc/history-reclamation/v1")

const mvccReclamationReceiptFile = "mvcc-reclamation-receipts.json"

type MVCCHistoryReclamation struct {
	Hold         MVCCHistoryHold
	Key          []byte
	AnchorTS     uint64
	AnchorDigest [32]byte
	DeleteIndex  uint64
}

func (r MVCCHistoryReclamation) matches(other MVCCHistoryReclamation) bool {
	return r.DeleteIndex == other.DeleteIndex && r.sameTarget(other)
}

func (r MVCCHistoryReclamation) sameTarget(other MVCCHistoryReclamation) bool {
	return r.matchesKey(other) && r.AnchorTS == other.AnchorTS && r.AnchorDigest == other.AnchorDigest
}

func (r MVCCHistoryReclamation) matchesKey(other MVCCHistoryReclamation) bool {
	return r.Hold.Floor == other.Hold.Floor && r.Hold.samePreparation(other.Hold) && bytes.Equal(r.Key, other.Key)
}

func (r MVCCHistoryReclamation) validTarget() bool {
	return r.Hold.valid() && r.AnchorTS != 0 && r.AnchorTS <= r.Hold.Floor && r.AnchorDigest != [32]byte{} &&
		!beforeScanStart(r.Key, r.Hold.Start) && !pastScanEnd(r.Key, r.Hold.End)
}

type MVCCHistoryReclamationEvidence struct {
	Replica, DeleteIndex uint64
	FSMGeneration        [16]byte
}

type MVCCHistoryReclaimer interface {
	BeginMVCCHistoryReclamation(context.Context, MVCCHistoryReclamation) error
	ReadMVCCHistoryReclamation(context.Context, MVCCHistoryReclamation) (MVCCHistoryReclamation, bool, error)
	RecheckMVCCHistoryReclamation(context.Context, MVCCHistoryReclamation, uint64) (MVCCHistoryReclamationEvidence, error)
	ReleaseMVCCHistoryReclamation(context.Context, uint64, MVCCHistoryReclamation) error
}

type mvccReclamationState struct {
	MVCCHistoryReclamation
	ReleaseIndex uint64
}

type mvccReclamationReceipts struct {
	Replica    uint64
	Generation [16]byte
	Checked    []MVCCHistoryReclamation
}

func (s *pebbleStore) loadMVCCReclamations() error {
	applied, _, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	states, err := s.readMVCCReclamations(s.db, applied)
	if err != nil {
		return err
	}
	s.mvccReclamationAcks = mvccReclamationReceipts{}
	s.mvccReclamations = states
	if len(states) == 0 {
		return nil
	}
	if err := s.readMVCCReclamationReceipts(); err != nil {
		// A missing or damaged local receipt cannot open the range. The
		// replicated deletion record is sufficient to repeat the check.
		s.mvccReclamationAcks = mvccReclamationReceipts{}
		s.log.Warn("Ignoring local MVCC reclamation receipts", "error", err)
	}
	return nil
}

func (s *pebbleStore) readMVCCReclamations(db pebble.Reader, applied uint64) ([]mvccReclamationState, error) {
	raw, err := raftControlKey(mvccHistoryReclamationKey)
	if err != nil {
		return nil, err
	}
	key := s.keys.meta(raw)
	value, closer, err := db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	data, err := s.decodeRaftControlValue(key, value)
	if err := errors.Join(err, closer.Close()); err != nil {
		return nil, err
	}
	var states []mvccReclamationState
	if err := decodeOnlineTransfer(data, &states); err != nil {
		return nil, err
	}
	if err := validateRecoveredMVCCReclamations(states, applied); err != nil {
		return nil, err
	}
	return states, nil
}

func validateRecoveredMVCCReclamations(states []mvccReclamationState, applied uint64) error {
	var previous uint64
	for _, state := range states {
		if !validRecoveredMVCCReclamation(state, previous, applied) {
			return errors.WithStack(ErrStaleMVCCHistoryHold)
		}
		previous = state.DeleteIndex
	}
	return nil
}

func validRecoveredMVCCReclamation(state mvccReclamationState, previous, applied uint64) bool {
	return state.validTarget() && state.DeleteIndex > max(previous, state.Hold.PrepareIndex) &&
		state.DeleteIndex <= applied && (state.ReleaseIndex == 0 || (state.ReleaseIndex > state.DeleteIndex && state.ReleaseIndex <= applied))
}

func (s *pebbleStore) verifySnapshotMVCCReclamations(db pebble.Reader, index uint64) error {
	states, err := s.readMVCCReclamations(db, index)
	if err != nil {
		return err
	}
	if err := verifyRetainedMVCCReclamations(s.mvccReclamations, states, index); err != nil {
		return err
	}
	return s.verifyReclaimedRows(context.Background(), db, states)
}

func verifyRetainedMVCCReclamations(previous, states []mvccReclamationState, index uint64) error {
	for _, old := range previous {
		if old.DeleteIndex <= index && !slices.ContainsFunc(states, func(next mvccReclamationState) bool {
			return old.matches(next.MVCCHistoryReclamation) &&
				(old.ReleaseIndex == 0 || old.ReleaseIndex > index || old.ReleaseIndex == next.ReleaseIndex)
		}) {
			return errors.New("Raft snapshot omits a committed MVCC reclamation boundary")
		}
	}
	return nil
}

func (s *pebbleStore) verifyReclaimedRows(ctx context.Context, db pebble.Reader, states []mvccReclamationState) error {
	for _, state := range states {
		if err := s.visitReclaimedVersions(ctx, db, state.MVCCHistoryReclamation,
			func([]byte) error { return ErrMVCCHistoryRangeFence }); err != nil {
			return errors.Wrap(err, "verify reclaimed MVCC rows")
		}
	}
	return nil
}

func (s *pebbleStore) readMVCCReclamationReceipts() error {
	file, err := atomicdir.OpenFile(filepath.Join(s.dir, mvccReclamationReceiptFile), os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&s.mvccReclamationAcks); err != nil {
		return errors.WithStack(err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("unexpected content after MVCC reclamation receipts")
	}
	return nil
}

func (s *pebbleStore) reclamationOpen(state mvccReclamationState) bool {
	return state.ReleaseIndex != 0 && s.mvccReclamationAcks.Replica != 0 && s.mvccReclamationAcks.Generation != [16]byte{} &&
		slices.ContainsFunc(s.mvccReclamationAcks.Checked, state.matches)
}

type mvccReplicatedApplyKey struct{}
type mvccInternalControlReadKey struct{}

// WithReplicatedApply identifies internal reads belonging to a committed Raft
// entry. Those reads use the replicated deletion boundary, independent of
// whether this replica has confirmed the current FSM directory for serving.
func WithReplicatedApply(ctx context.Context) context.Context {
	return context.WithValue(ctx, mvccReplicatedApplyKey{}, true)
}

// WithInternalControlRead lets the named replicated control key be recovered
// before this replica has rechecked a newly installed FSM generation. Only
// that exact key bypasses the local serving fence.
func WithInternalControlRead(ctx context.Context, key []byte) context.Context {
	return context.WithValue(ctx, mvccInternalControlReadKey{}, string(key))
}

func (s *pebbleStore) encodeReclamationCheckedVersion(key []byte, ts uint64) ([]byte, error) {
	for _, state := range s.mvccReclamations {
		if ts <= state.AnchorTS && bytes.Equal(key, state.Key) {
			return nil, ErrMVCCReclaimedVersion
		}
	}
	return s.keys.encodeVersion(key, ts)
}

func (s *pebbleStore) checkMVCCReclamationKey(ctx context.Context, key []byte) error {
	if len(s.mvccReclamations) == 0 || ctx.Value(mvccReplicatedApplyKey{}) != nil || ctx.Value(mvccInternalControlReadKey{}) == string(key) {
		return nil
	}
	for _, state := range s.mvccReclamations {
		if !beforeScanStart(key, state.Hold.Start) && !pastScanEnd(key, state.Hold.End) && !s.reclamationOpen(state) {
			return ErrMVCCHistoryRangeFence
		}
	}
	return nil
}

func (s *pebbleStore) checkMVCCReclamationScan(ctx context.Context, start, end []byte) error {
	if len(s.mvccReclamations) == 0 || ctx.Value(mvccReplicatedApplyKey{}) != nil {
		return nil
	}
	for _, state := range s.mvccReclamations {
		if !pastScanEnd(start, state.Hold.End) && !pastScanEnd(state.Hold.Start, end) && !s.reclamationOpen(state) {
			return ErrMVCCHistoryRangeFence
		}
	}
	return nil
}

func (s *pebbleStore) BeginMVCCHistoryReclamation(ctx context.Context, reclaim MVCCHistoryReclamation) error {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	return s.BeginMVCCHistoryReclamationAfterOpen(ctx, reclaim)

	// Remove the anchor and every value it could hide in one FSM commit.
	// Physical rows may already be absent on a replica whose GC ran earlier.

}

// ReadMVCCHistoryReclamation also verifies the pre-deletion source fence if
// there is no deletion yet. The caller uses that result to drain existing pins.
func (s *pebbleStore) ReadMVCCHistoryReclamation(ctx context.Context, reclaim MVCCHistoryReclamation) (MVCCHistoryReclamation, bool, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCHistoryReclamation{}, false, err
	}
	return s.ReadMVCCHistoryReclamationAfterOpen(ctx, reclaim)

}

func (s *pebbleStore) mvccReclamationSourceFenced(h MVCCHistoryHold) bool {
	return slices.ContainsFunc(s.migrationReadinessCache, func(guard TargetStagedReadinessState) bool {
		return guard.JobID == h.Source.JobID && guard.MigrationJobID == h.Source.JobID &&
			guard.Armed && guard.SourceReadFence && guard.SourceWriteFence && guard.MinWriteTSExclusive >= h.Floor &&
			bytes.Equal(guard.RouteStart, h.Start) && bytes.Equal(guard.RouteEnd, h.End) &&
			((guard.RouteEnd == nil) == (h.End == nil))
	})
}

func (s *pebbleStore) reclamationForKey(reclaim MVCCHistoryReclamation) int {
	return slices.IndexFunc(s.mvccReclamations, func(state mvccReclamationState) bool { return state.matchesKey(reclaim) })
}

func (s *pebbleStore) verifyMVCCReclamationAnchor(reclaim MVCCHistoryReclamation) error {
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()
	if !s.seekLogicalVersion(iter, reclaim.Key, reclaim.Hold.Floor) {
		return errors.Join(errors.New("confirmed MVCC reclamation anchor is missing"), iter.Error())
	}
	ts, _ := s.keys.exactVersion(iter.Key(), reclaim.Key)
	anchor, err := s.decodeExportedPebbleVersion(iter, reclaim.Key, ts, 0, nil)
	if err != nil {
		return err
	}
	if ts != reclaim.AnchorTS || MVCCPromotionDigest(anchor) != reclaim.AnchorDigest {
		return errors.New("confirmed MVCC reclamation anchor differs from the retained version")
	}
	return nil
}

func (s *pebbleStore) visitReclaimedVersions(ctx context.Context, db pebble.Reader, reclaim MVCCHistoryReclamation, visit func([]byte) error) error {
	bounds := pebble.IterOptions{LowerBound: s.keys.point(reclaim.Key, reclaim.AnchorTS), UpperBound: s.keys.versionEnd(reclaim.Key)}
	iter, err := db.NewIterWithContext(ctx, &bounds)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if ts, exact := s.keys.exactVersion(iter.Key(), reclaim.Key); exact && ts <= reclaim.AnchorTS {
			if err := visit(iter.Key()); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	return errors.WithStack(iter.Error())
}

func (s *pebbleStore) commitMVCCReclamations(batch *pebble.Batch, index uint64, states []mvccReclamationState) error {
	current, _, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	if index <= current {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if err := s.stageOnlineMetadataBatch(batch, mvccHistoryReclamationKey, states); err != nil {
		return err
	}
	if err := s.keys.stageAppliedIndex(batch, index); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return errors.WithStack(err)
	}
	s.mvccReclamations = states
	return nil
}

func (s *pebbleStore) RecheckMVCCHistoryReclamation(ctx context.Context, reclaim MVCCHistoryReclamation, replica uint64) (MVCCHistoryReclamationEvidence, error) {
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCHistoryReclamationEvidence{}, err
	}
	i := s.reclamationForKey(reclaim)
	if replica == 0 || i < 0 || !s.mvccReclamations[i].matches(reclaim) {
		return MVCCHistoryReclamationEvidence{}, errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	receipts := s.mvccReclamationAcks
	if receipts.Replica != replica {
		receipts = mvccReclamationReceipts{Replica: replica}
	}
	if !slices.ContainsFunc(receipts.Checked, reclaim.matches) {
		var err error
		receipts, err = s.recordMVCCReclamationRecheck(ctx, receipts, s.mvccReclamations[i].MVCCHistoryReclamation)
		if err != nil {
			return MVCCHistoryReclamationEvidence{}, err
		}
	}
	return MVCCHistoryReclamationEvidence{Replica: replica, DeleteIndex: reclaim.DeleteIndex, FSMGeneration: receipts.Generation}, nil
}

func (s *pebbleStore) recordMVCCReclamationRecheck(ctx context.Context, receipts mvccReclamationReceipts, reclaim MVCCHistoryReclamation) (mvccReclamationReceipts, error) {
	if err := s.visitReclaimedVersions(ctx, s.db, reclaim, func([]byte) error { return ErrMVCCHistoryRangeFence }); err != nil {
		return mvccReclamationReceipts{}, err
	}
	if err := s.db.LogData(nil, pebble.Sync); err != nil {
		return mvccReclamationReceipts{}, errors.WithStack(err)
	}
	if receipts.Generation == [16]byte{} {
		if _, err := rand.Read(receipts.Generation[:]); err != nil {
			return mvccReclamationReceipts{}, errors.WithStack(err)
		}
	}
	// Keep the acknowledged record from the selected database, rather
	// than retaining caller-owned range slices in the receipt cache.
	receipts.Checked = append(slices.Clone(receipts.Checked), reclaim)
	if err := s.writeMVCCReclamationReceipts(receipts); err != nil {
		return mvccReclamationReceipts{}, err
	}
	s.mvccReclamationAcks = receipts
	return receipts, nil
}

func (s *pebbleStore) writeMVCCReclamationReceipts(receipts mvccReclamationReceipts) error {
	tmp, err := os.CreateTemp(s.dir, ".mvcc-reclamation-*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.Remove(tmp.Name())
	writeErr := json.NewEncoder(tmp).Encode(receipts)
	if err := errors.Join(writeErr, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(tmp.Name(), filepath.Join(s.dir, mvccReclamationReceiptFile)); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(s.dir)
}

func (s *pebbleStore) ReleaseMVCCHistoryReclamation(ctx context.Context, index uint64, reclaim MVCCHistoryReclamation) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	i := s.reclamationForKey(reclaim)
	if i < 0 || !s.mvccReclamations[i].matches(reclaim) {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if s.mvccReclamations[i].ReleaseIndex != 0 {
		return nil
	}
	states := slices.Clone(s.mvccReclamations)
	states[i].ReleaseIndex = index
	batch := s.db.NewBatch()
	defer batch.Close()
	return s.commitMVCCReclamations(batch, index, states)
}
func (s *pebbleStore) BeginMVCCHistoryReclamationAfterOpen(ctx context.Context, reclaim MVCCHistoryReclamation) error {

	hold, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return err
	}
	if !exists || !reclaim.validTarget() || !hold.Hold.samePreparation(reclaim.Hold) || hold.Hold.Floor != reclaim.Hold.Floor {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if s.reclamationForKey(reclaim) != -1 {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if !s.mvccReclamationSourceFenced(reclaim.Hold) {
		return errors.WithStack(ErrMVCCHistoryRangeFence)
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.verifyMVCCReclamationAnchor(reclaim); err != nil {
		return err
	}

	if err := s.visitReclaimedVersions(ctx, s.db, reclaim, func(key []byte) error { return batch.Delete(key, nil) }); err != nil {
		return err
	}
	reclaim.Key = bytes.Clone(reclaim.Key)
	reclaim.Hold.Start = bytes.Clone(reclaim.Hold.Start)
	reclaim.Hold.End = bytes.Clone(reclaim.Hold.End)
	states := append(slices.Clone(s.mvccReclamations), mvccReclamationState{MVCCHistoryReclamation: reclaim})
	return s.commitMVCCReclamations(batch, reclaim.DeleteIndex, states)
}

func (s *pebbleStore) ReadMVCCHistoryReclamationAfterOpen(ctx context.Context, reclaim MVCCHistoryReclamation) (MVCCHistoryReclamation, bool, error) {

	if err := ctx.Err(); err != nil {
		return MVCCHistoryReclamation{}, false, errors.WithStack(err)
	}
	if i := s.reclamationForKey(reclaim); i >= 0 {
		if !s.mvccReclamations[i].sameTarget(reclaim) {
			return MVCCHistoryReclamation{}, false, errors.WithStack(ErrStaleMVCCHistoryHold)
		}
		return s.mvccReclamations[i].MVCCHistoryReclamation, s.mvccReclamations[i].ReleaseIndex != 0, nil
	}
	hold := reclaim.Hold
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	current, found, err := s.readMVCCHistoryHold()
	if err != nil {
		return MVCCHistoryReclamation{}, false, err
	}
	if !found || !reclaim.validTarget() || !current.Hold.samePreparation(hold) || current.Hold.Floor != hold.Floor {
		return MVCCHistoryReclamation{}, false, errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if !s.mvccReclamationSourceFenced(hold) {
		return MVCCHistoryReclamation{}, false, errors.WithStack(ErrMVCCHistoryRangeFence)
	}
	return reclaim, false, nil
}
