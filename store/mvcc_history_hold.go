package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var (
	ErrStaleMVCCHistoryHold = errors.New("MVCC history hold differs from the applied retention contract")
	ErrMVCCHistoryHeld      = errors.New("MVCC history retention is held by Raft")
)

var mvccHistoryHoldKey = []byte(RaftControlReceiptKeyPrefix + "mvcc/history-hold/v1")

func isMVCCHistoryControlKey(key []byte) bool {
	return bytes.Equal(key, mvccHistoryHoldKey) || bytes.Equal(key, mvccHistoryReclamationKey)
}

type MVCCHistoryHoldPhase uint8

const (
	MVCCHistoryPrepare MVCCHistoryHoldPhase = iota + 1
	MVCCHistoryConfirm
	MVCCHistoryRelease
)

// MVCCHistoryHold freezes local GC while the group agrees on a common floor.
// The logical range confines explicit cleanup. The lower-level GC hold is
// group-wide so a legacy physical version run cannot cross its boundary.
type MVCCHistoryHold struct {
	Source              MigrationCaptureIdentity
	ConfigurationIndex  uint64
	PrepareIndex, Floor uint64
	Start, End          []byte
}

type mvccHistoryState struct {
	Confirmation *v4HoldConfirmation `json:",omitempty"`
	Hold         MVCCHistoryHold
	Cursor       []byte
	Done         bool
	Scope        []byte `json:",omitempty"`
}

type MVCCHistoryWatermarks struct {
	Pending, Committed uint64
}

type MVCCHistoryRetainer interface {
	// A transition consumes a new Raft index. An index already covered by
	// the durable marker returns ErrStaleMVCCHistoryHold without writing.
	ApplyMVCCHistoryHold(context.Context, uint64, MVCCHistoryHold, MVCCHistoryHoldPhase) (MVCCHistoryWatermarks, error)
	ReadMVCCHistoryHold(context.Context) (MVCCHistoryHold, MVCCHistoryWatermarks, bool, error)
}

func (s *pebbleStore) ReadMVCCHistoryHold(ctx context.Context) (MVCCHistoryHold, MVCCHistoryWatermarks, bool, error) {
	if err := ctx.Err(); err != nil {
		return MVCCHistoryHold{}, MVCCHistoryWatermarks{}, false, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCHistoryHold{}, MVCCHistoryWatermarks{}, false, err
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	state, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return MVCCHistoryHold{}, MVCCHistoryWatermarks{}, false, err
	}
	return state.Hold, MVCCHistoryWatermarks{Pending: s.pendingMinRetainedTS, Committed: s.minRetainedTS}, exists, nil
}

// The caller holds dbMu for the metadata read.
func (s *pebbleStore) readMVCCHistoryHold() (mvccHistoryState, bool, error) {
	var state mvccHistoryState
	if err := s.requireOpenDBLocked(); err != nil {
		return state, false, err
	}
	// A legacy-format database can inherit a hold from a memory snapshot.
	err := s.readOnlineMetadataLocked(mvccHistoryHoldKey, &state)
	if errors.Is(err, ErrKeyNotFound) {
		return state, false, nil
	}
	return state, err == nil, err
}

// Call with dbMu and either maintenanceMu or applyMu held. Hold changes
// acquire both, so neither a retirement nor a physical deletion can race it.
func (s *pebbleStore) checkMVCCHistoryUnheldLocked() error {
	if _, held, err := s.readMVCCHistoryHold(); err != nil {
		return err
	} else if held {
		return errors.WithStack(ErrMVCCHistoryHeld)
	}
	return nil
}

// The Raft entry scope already holds applyMu.
func (s *pebbleStore) checkMVCCHistoryUnheld() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.checkMVCCHistoryUnheldLocked()
}

// Legacy cleanup and promotion both remove their input versions.
func (s *pebbleStore) checkPhysicalMigrationCleanupLocked() error {
	if s.usesLogicalMVCCRules() {
		return errors.WithStack(ErrLogicalHistoryCommandRequired)
	}
	return s.checkMVCCHistoryUnheldLocked()
}

// Verify the received generation's own retention state. The active FSM's
// watermarks are irrelevant once the candidate becomes the selected view.
func (s *pebbleStore) verifySnapshotMVCCHistoryHold(db pebble.Reader, index uint64) error {
	raw, err := raftControlKey(mvccHistoryHoldKey)
	if err != nil {
		return err
	}
	key := s.keys.meta(raw)
	value, closer, err := db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	body, err := s.decodeRaftControlValue(key, value)
	if err := errors.Join(err, closer.Close()); err != nil {
		return err
	}
	var state mvccHistoryState
	if err := decodeOnlineTransfer(body, &state); err != nil {
		return errors.Join(ErrStaleMVCCHistoryHold, err)
	}
	if !state.validConfirmation(index) {
		return ErrStaleMVCCHistoryHold
	}
	return s.verifySnapshotMVCCWatermark(db, index, state.Hold)
}

func (s *pebbleStore) verifySnapshotMVCCWatermark(db pebble.Reader, index uint64, hold MVCCHistoryHold) error {
	if !hold.valid() || hold.PrepareIndex > index {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if hold.Floor == 0 {
		return nil
	}
	meta, err := readPebbleMetadata(formattedSnapshotMetadata{db, s.keys})
	if err != nil {
		return err
	}
	if meta.MinRetainedTS != hold.Floor || meta.PendingMinRetainedTS != 0 {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	return nil
}

func (s *pebbleStore) ApplyMVCCHistoryHold(ctx context.Context, index uint64, hold MVCCHistoryHold, phase MVCCHistoryHoldPhase) (MVCCHistoryWatermarks, error) {
	return s.applyHistoryTransition(ctx, index, hold, phase, nil)
}

func (s *pebbleStore) applyHistoryTransition(ctx context.Context, index uint64, hold MVCCHistoryHold, phase MVCCHistoryHoldPhase, proof *v4HoldConfirmation) (MVCCHistoryWatermarks, error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCHistoryWatermarks{}, err
	}

	if err := ctx.Err(); err != nil {
		return MVCCHistoryWatermarks{}, errors.WithStack(err)
	}
	report := MVCCHistoryWatermarks{Pending: s.pendingMinRetainedTS, Committed: s.minRetainedTS}
	state, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return report, err
	}
	if err := s.validateMVCCHistoryHold(index, hold, phase, state, exists); err != nil {
		return report, err
	}
	if err := s.checkHistoryParticipant(ctx, &state, hold, phase, proof); err != nil {
		return report, err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.stageMVCCHistoryHold(batch, index, hold, phase, state); err != nil {
		return report, err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return report, errors.WithStack(err)
	}
	if phase == MVCCHistoryConfirm {
		s.minRetainedTS, s.pendingMinRetainedTS = hold.Floor, 0
	}
	return report, nil
}

func (s *pebbleStore) checkHistoryParticipant(ctx context.Context, state *mvccHistoryState, h MVCCHistoryHold, phase MVCCHistoryHoldPhase, proof *v4HoldConfirmation) error {
	if phase == MVCCHistoryRelease {
		return s.checkV4ParticipantUnprepared(h.Source.JobID)
	}
	if proof != nil {
		return s.bindV4Confirmation(ctx, state, h, proof)
	}
	return nil
}

// Called with dbMu held. Receipt publication takes dbMu exclusively.
// An unresolved prepare pins both the hold and its retained anchor.
func (s *pebbleStore) checkV4ParticipantUnprepared(job uint64) error {
	var receipt v4ParticipantReceipt
	err := s.readOnlineMetadataLocked(v4ParticipantKey(job), &receipt)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.WithStack(ErrMVCCHistoryHeld)
}

func (s *pebbleStore) validateMVCCHistoryHold(index uint64, proposed MVCCHistoryHold, phase MVCCHistoryHoldPhase, state mvccHistoryState, exists bool) error {
	applied, _, err := s.readAppliedIndexWithWidthLocked(true)
	if err != nil {
		return err
	}
	if index <= applied {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	// A legacy store can release a matching hold inherited by restore.
	if (!s.usesLogicalMVCCRules() && phase != MVCCHistoryRelease) || !proposed.valid() || index < proposed.PrepareIndex {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if !validMVCCHistoryHoldTransition(index, proposed, phase, state, exists) {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if phase == MVCCHistoryConfirm && proposed.Floor < s.effectiveMinRetainedTSLocked() {
		return errors.New("confirmed MVCC retention is below the prepared local GC watermark")
	}
	return nil
}

func validMVCCHistoryHoldTransition(index uint64, proposed MVCCHistoryHold, phase MVCCHistoryHoldPhase, state mvccHistoryState, exists bool) bool {
	switch phase {
	case MVCCHistoryPrepare:
		return !exists && proposed.Floor == 0 && index == proposed.PrepareIndex
	case MVCCHistoryConfirm:
		return matchesPreparedHistoryHold(proposed, state, exists) && state.Hold.Floor == 0 && proposed.Floor != 0
	case MVCCHistoryRelease:
		return matchesPreparedHistoryHold(proposed, state, exists) && proposed.Floor == state.Hold.Floor
	default:
		return false
	}
}

func matchesPreparedHistoryHold(proposed MVCCHistoryHold, state mvccHistoryState, exists bool) bool {
	return exists && proposed.samePreparation(state.Hold)
}

func (h MVCCHistoryHold) valid() bool {
	return h.Source.JobID != 0 && h.Source.Generation != 0 && h.Source.Lineage != [32]byte{} &&
		h.PrepareIndex > h.ConfigurationIndex && h.ConfigurationIndex != 0 && !pastScanEnd(h.Start, h.End)
}

func (h MVCCHistoryHold) samePreparation(other MVCCHistoryHold) bool {
	return h.PrepareIndex == other.PrepareIndex && h.SameHistoryJob(other)
}

func (h MVCCHistoryHold) SameHistoryJob(other MVCCHistoryHold) bool {
	return h.Source == other.Source && h.ConfigurationIndex == other.ConfigurationIndex &&
		bytes.Equal(h.Start, other.Start) && ((h.End == nil) == (other.End == nil)) && bytes.Equal(h.End, other.End)
}

func (s *pebbleStore) stageMVCCHistoryHold(batch *pebble.Batch, index uint64, hold MVCCHistoryHold,
	phase MVCCHistoryHoldPhase, state mvccHistoryState,
) error {
	if err := s.keys.stageAppliedIndex(batch, index); err != nil {
		return err
	}
	if phase == MVCCHistoryRelease {
		raw, err := raftControlKey(mvccHistoryHoldKey)
		if err != nil {
			return err
		}
		return errors.WithStack(batch.Delete(s.keys.meta(raw), nil))
	}
	if phase == MVCCHistoryConfirm {
		if err := setPebbleUint64InBatch(batch, s.keys.meta(metaMinRetainedTSBytes), hold.Floor); err != nil {
			return err
		}
		if err := batch.Delete(s.keys.meta(metaPendingMinRetainedTSBytes), nil); err != nil {
			return errors.WithStack(err)
		}
	}
	state.Hold = hold
	return s.stageOnlineMetadataBatch(batch, mvccHistoryHoldKey, state)
}
