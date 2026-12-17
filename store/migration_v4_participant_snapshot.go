package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Only one unresolved participant can own the group's single retention hold.
// Check the candidate's own evidence even when installing on an empty replica.
type v4SnapshotParticipant struct {
	raw     []byte
	receipt v4ParticipantReceipt
	budget  v4ControlBudget
}

func (p *v4SnapshotParticipant) readBudget(raw []byte) error {
	p.budget = newV4ControlBudget()
	_, err := p.budget.loadLedger(raw, false)
	if err != nil || !p.budget.certified {
		return errors.Join(errV4ParticipantEvidence, ErrInvalidExportBudget, err)
	}
	return nil
}

func (p v4SnapshotParticipant) permits(next v4SnapshotParticipant) bool {
	// Stream entries can debit the certified ledger after PREPARE.
	return p.raw == nil || (bytes.Equal(p.raw, next.raw) &&
		next.budget.records <= p.budget.records && next.budget.remainingBytes <= p.budget.remainingBytes)
}

func (p *v4SnapshotParticipant) read(key, raw []byte) error {
	if p.raw != nil {
		return errV4ParticipantEvidence
	}
	if err := decodeOnlineTransfer(raw, &p.receipt); err != nil {
		return err
	}
	job := binary.BigEndian.Uint64(key[len(v4ParticipantPrefix):])
	if !p.receipt.matchesParticipant(p.receipt.Prepare.participantIdentity(), job) {
		return errV4ParticipantEvidence
	}
	p.raw = raw
	return nil
}

func (p v4SnapshotParticipant) verify(ctx context.Context, st RaftControlMetadataReader, applied uint64, marks MVCCHistoryWatermarks) error {
	if err := checkV4Activation(ctx, st, p.receipt.Prepare.Activation); err != nil {
		return err
	}
	h := p.receipt.Prepare.Hold
	if p.receipt.Index > applied || marks.Pending != 0 || marks.Committed != h.Floor {
		return errV4ParticipantEvidence
	}
	raw, err := st.ReadRaftControlMetadata(ctx, mvccHistoryHoldKey)
	if err != nil {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	var state mvccHistoryState
	if err := decodeOnlineTransfer(raw, &state); err != nil {
		return err
	}
	if !state.matchesParticipant(p.receipt) {
		return errV4ParticipantEvidence
	}
	return checkV4RetainedHold(ctx, st, h, applied)
}

func memorySnapshotParticipant(control map[string][]byte) (p v4SnapshotParticipant, err error) {
	for k, v := range control {
		if isV4ParticipantKey([]byte(k)) {
			if err := p.read([]byte(k), v); err != nil {
				return p, err
			}
		}
	}
	if p.raw != nil {
		err = p.readBudget(control[v4ControlBudgetKey])
	}
	return p, err
}

func (s *mvccStore) verifyParticipantSnapshot(candidate *mvccStore) error {
	if err := memoryDataImage(candidate.raftControl).verifyReplacement(memoryDataImage(s.raftControl)); err != nil {
		return err
	}
	if err := verifyMemoryRouteRestore(s.raftControl, candidate.raftControl); err != nil {
		return err
	}
	next, err := memorySnapshotParticipant(candidate.raftControl)
	if err != nil {
		return err
	}
	old, err := memorySnapshotParticipant(s.raftControl)
	if err != nil {
		return err
	}
	if !old.permits(next) {
		return errV4ParticipantEvidence
	}
	if next.raw != nil {
		if err := next.verify(context.Background(), candidate, candidate.controlAppliedIndex, MVCCHistoryWatermarks{Committed: candidate.minRetainedTS}); err != nil {
			return err
		}
	}
	return s.verifyCarriedMemoryHold(candidate, old.receipt.Prepare.Cut)
}

func (s *mvccStore) verifyCarriedMemoryHold(candidate *mvccStore, cut uint64) error {
	old, carried := s.raftControl[string(mvccHistoryHoldKey)], candidate.raftControl[string(mvccHistoryHoldKey)]
	if old == nil || carried == nil {
		return nil
	}
	var prior, next mvccHistoryState
	if err := decodeOnlineTransfer(old, &prior); err != nil {
		return err
	}
	if err := decodeOnlineTransfer(carried, &next); err != nil {
		return err
	}
	if !sameConfirmedSnapshotHold(prior.Hold, next.Hold) {
		return nil
	}
	if !prior.sameConfirmation(next) {
		return errV4ParticipantEvidence
	}
	if err := s.verifyMemorySnapshotHistory(candidate, next.Hold, cut); err != nil || cut == 0 {
		return err
	}
	// An extra key or version in the drained interval can change a cut read too.
	return candidate.verifyMemorySnapshotHistory(s, next.Hold, cut)
}

func sameConfirmedSnapshotHold(a, b MVCCHistoryHold) bool {
	return a.Floor != 0 && a.Floor == b.Floor && a.samePreparation(b)
}

func (s *mvccStore) verifyMemorySnapshotHistory(candidate *mvccStore, h MVCCHistoryHold, cut uint64) error {
	for key, raw := range s.v4MemoryKeys(h.Start, h.End) {
		rows, _ := raw.([]VersionedValue)
		if bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix)) || v4ControlSlot(key, rows) {
			continue
		}
		v, _ := candidate.tree.Get(key)
		got, _ := v.([]VersionedValue)
		n, m := versionUpperBound(rows, h.Floor), versionUpperBound(got, h.Floor)
		if n > 0 && (m == 0 || !snapshotAnchorRetained(got[m-1], rows[n-1], cut != 0)) {
			return errV4ParticipantEvidence
		}
		if cut != 0 && !slices.EqualFunc(rows[n:versionUpperBound(rows, cut)], got[m:versionUpperBound(got, cut)], sameSnapshotVersion) {
			return errV4ParticipantEvidence
		}
	}
	return nil
}

func snapshotAnchorRetained(a, b VersionedValue, prepared bool) bool {
	// Prior to the drained fence a newer commit through the floor can
	// legitimately supersede a key's former anchor.
	if !prepared && a.TS > b.TS {
		return true
	}
	return sameSnapshotVersion(a, b)
}

func sameSnapshotVersion(a, b VersionedValue) bool {
	return a.TS == b.TS && a.Tombstone == b.Tombstone && a.ExpireAt == b.ExpireAt &&
		a.adoptionEpoch == b.adoptionEpoch && bytes.Equal(a.Value, b.Value)
}

func (s *pebbleStore) snapshotParticipant() (p v4SnapshotParticipant, err error) {
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + v4ParticipantPrefix))
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return p, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.First(); ok; ok = it.Next() {
		key := s.keys.rawMetadata(it.Key())[len(RaftControlMetadataPrefix):]
		if !isV4ParticipantKey(key) {
			continue
		}
		v, err := it.ValueAndErr()
		if err != nil {
			return p, errors.WithStack(err)
		}
		raw, err := s.decodeRaftControlValue(it.Key(), v)
		if err != nil {
			return p, err
		}
		if err := p.read(key, raw); err != nil {
			return p, err
		}
	}
	if err := it.Error(); err != nil {
		return p, errors.WithStack(err)
	}
	if p.raw != nil {
		raw, err := s.readControlMetadataLocked([]byte(v4ControlBudgetKey))
		if err != nil {
			return p, errors.Join(errV4ParticipantEvidence, err)
		}
		err = p.readBudget(raw)
		return p, err
	}
	return p, nil
}

func (s *pebbleStore) verifyParticipantSnapshotDirectory(dir string, keys pebbleKeyFormat, commit *snapshotRestoreCommit) error {
	db, err := openMigrationDB(dir, keys.comparer(), true)
	if err != nil {
		return err
	}
	candidate := &pebbleStore{db: db, keys: keys, cipher: s.cipher}
	if commit != nil && commit.tail != nil {
		candidate.cipher = commit.tail.cipher
	}
	if commit == nil || (commit.index == 0 && !commit.external) {
		if err := s.verifyUnindexedRouteRestore(candidate); err != nil {
			return errors.Join(err, db.Close())
		}
	}
	return errors.Join(s.verifyParticipantSnapshot(candidate), db.Close())
}

func (s *pebbleStore) verifyParticipantSnapshot(candidate *pebbleStore) error {
	if err := s.verifyDataReplacement(candidate); err != nil {
		return err
	}
	next, err := candidate.snapshotParticipant()
	if err != nil {
		return err
	}
	old, err := s.snapshotParticipant()
	if err != nil {
		return err
	}
	if !old.permits(next) {
		return errV4ParticipantEvidence
	}
	if next.raw != nil {
		if err := candidate.verifySnapshotReceipt(next); err != nil {
			return err
		}
	}
	return s.verifyCarriedPebbleHold(candidate, old.receipt.Prepare.Cut)
}

func (s *pebbleStore) verifySnapshotReceipt(p v4SnapshotParticipant) error {
	meta, err := readPebbleMetadata(formattedSnapshotMetadata{s.db, s.keys})
	if err != nil {
		return err
	}
	return p.verify(context.Background(), s, meta.AppliedIndex, MVCCHistoryWatermarks{
		Pending: meta.PendingMinRetainedTS, Committed: meta.MinRetainedTS,
	})
}

func (s *pebbleStore) verifyCarriedPebbleHold(candidate *pebbleStore, cut uint64) error {
	prior, exists, err := s.readMVCCHistoryHold()
	if err != nil || !exists || prior.Hold.Floor == 0 {
		return err
	}
	next, exists, err := candidate.readMVCCHistoryHold()
	if err != nil || !exists || !sameConfirmedSnapshotHold(prior.Hold, next.Hold) {
		return err
	}
	if !prior.sameConfirmation(next) {
		return errV4ParticipantEvidence
	}
	return s.verifyCarriedPebbleHistory(candidate, prior, cut)
}

func (s *pebbleStore) verifyCarriedPebbleHistory(candidate *pebbleStore, prior mvccHistoryState, cut uint64) error {
	deleted, err := candidate.snapshotHoldDeletions(prior.Hold, s.mvccReclamations)
	if err != nil {
		return err
	}
	if err := s.verifyPebbleSnapshotHistory(candidate, prior.Hold, cut, deleted); err != nil || cut == 0 {
		return err
	}
	return candidate.verifyPebbleSnapshotHistory(s, prior.Hold, cut, nil)
}

func (s *pebbleStore) verifyPebbleSnapshotHistory(candidate *pebbleStore, h MVCCHistoryHold, cut uint64, deleted map[string]MVCCHistoryReclamation) error {
	it, err := candidate.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer it.Close()
	_, err = s.walkHistoryVersions(context.Background(), h.Start, h.End, nil, nil, func(row MVCCVersion) (bool, bool, error) {
		if row.CommitTS > max(h.Floor, cut) {
			return false, false, nil
		}
		if bytes.HasPrefix(row.Key, []byte(s3keys.ChunkBlobPrefix)) {
			return true, false, nil
		}
		if row.CommitTS > h.Floor {
			err := candidate.checkSnapshotAnchor(it, row, row.CommitTS, true, MVCCHistoryReclamation{})
			return false, false, err
		}
		err := candidate.checkSnapshotAnchor(it, row, h.Floor, cut != 0, deleted[string(row.Key)])
		if errors.Is(err, errMissingMVCCCleanupAnchor) {
			return true, false, s.checkMissingSnapshotAnchor(row, h.Floor, err)
		}
		return true, false, err
	})
	return err
}

// A replica may already have collected a retired internal record before the
// hold was established. A missing user tombstone is still a missing anchor.
func (s *pebbleStore) checkMissingSnapshotAnchor(row MVCCVersion, floor uint64, missing error) error {
	if row.Tombstone && reclaimableInternalRecordKey(row.Key) {
		return nil
	}
	retired, err := s.v4RetiredMarker(s.db, row, floor)
	if err != nil || retired {
		return err
	}
	return missing
}

func (s *pebbleStore) checkSnapshotAnchor(it *pebble.Iterator, row MVCCVersion, floor uint64, prepared bool, deletion MVCCHistoryReclamation) error {
	if deletion.AnchorTS == row.CommitTS && deletion.AnchorDigest == MVCCPromotionDigest(row) {
		return nil
	}
	anchor, err := s.readMVCCHistoryCleanupAnchor(it, row.Key, floor)
	if err != nil {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	if !prepared && anchor.CommitTS > row.CommitTS {
		return nil
	}
	if anchor.adoptionEpoch != row.adoptionEpoch || MVCCPromotionDigest(anchor) != MVCCPromotionDigest(row) {
		return errV4ParticipantEvidence
	}
	return nil
}

func (s *pebbleStore) snapshotHoldDeletions(h MVCCHistoryHold, prior []mvccReclamationState) (map[string]MVCCHistoryReclamation, error) {
	applied, _, err := s.readAppliedIndexLocked()
	if err != nil {
		return nil, err
	}
	states, err := s.readMVCCReclamations(s.db, applied)
	if err != nil {
		return nil, err
	}
	deleted := make(map[string]MVCCHistoryReclamation)
	for _, state := range states {
		if state.Hold.samePreparation(h) {
			deleted[string(state.Key)] = state.MVCCHistoryReclamation
		}
	}
	for _, old := range prior {
		if !old.Hold.samePreparation(h) || old.matches(deleted[string(old.Key)]) {
			continue
		}
		// An earlier snapshot must still contain the anchor. A later one
		// must carry the deletion even when both databases lack its row.
		if applied >= old.DeleteIndex {
			return nil, errV4ParticipantEvidence
		}
		if err := s.verifyMVCCReclamationAnchor(old.MVCCHistoryReclamation); err != nil {
			return nil, errors.Join(errV4ParticipantEvidence, err)
		}
	}
	return deleted, nil
}
