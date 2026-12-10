package store

import (
	"bytes"
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var ErrStaleMVCCCleanupPlan = errors.New("MVCC deletion plan is outside its confirmed history hold")

type MVCCCleanupVersion struct {
	Key                  []byte
	CommitTS, AnchorTS   uint64
	Digest, AnchorDigest [32]byte
	Bytes                uint64
}

type MVCCCleanupPlan struct {
	Hold         MVCCHistoryHold
	Before, Next []byte
	Done         bool
	Versions     []MVCCCleanupVersion
}

type ExactMVCCCleaner interface {
	ApplyMVCCCleanupPlan(context.Context, CleanupVersionsOptions, MVCCCleanupPlan) (CleanupVersionsResult, error)
}

func (s *pebbleStore) ApplyMVCCCleanupPlan(ctx context.Context, opts CleanupVersionsOptions, plan MVCCCleanupPlan) (CleanupVersionsResult, error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	state, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if !exists || !matchesMVCCCleanupState(state, opts, plan) {
		return CleanupVersionsResult{}, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return CleanupVersionsResult{}, err
	}
	result, err := checkMVCCHistoryCleanup(opts, plan)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := s.commitMVCCCleanupPlan(ctx, opts.AppliedIndex, state, plan); err != nil {
		return CleanupVersionsResult{}, err
	}
	return result, nil
}

func matchesMVCCCleanupState(state mvccHistoryState, opts CleanupVersionsOptions, plan MVCCCleanupPlan) bool {
	return !state.Done && state.Hold.Floor != 0 && opts.AppliedIndex > plan.Hold.PrepareIndex &&
		opts.JobID == plan.Hold.Source.JobID && plan.Hold.samePreparation(state.Hold) &&
		plan.Hold.Floor == state.Hold.Floor && bytes.Equal(plan.Before, state.Cursor)
}

func checkMVCCHistoryCleanup(opts CleanupVersionsOptions, plan MVCCCleanupPlan) (CleanupVersionsResult, error) {
	result := CleanupVersionsResult{NextCursor: bytes.Clone(plan.Next), Done: plan.Done}
	if opts.MaxVersions <= 0 || len(plan.Versions) > opts.MaxVersions {
		return result, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	before, err := decodeExportCursor(plan.Before)
	if err != nil || !validMVCCPlanStartCursor(before) {
		return result, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = math.MaxUint64
	}
	for _, row := range plan.Versions {
		if err := checkMVCCCleanupVersion(opts, plan.Hold, row, before, maxBytes-result.DeletedBytes); err != nil {
			return result, err
		}
		result.DeletedRows++
		result.DeletedBytes += row.Bytes
		before = exportCursorPosition{key: row.Key, commitTS: row.CommitTS, hasKey: true}
	}
	if !validMVCCPlanNextCursor(plan.Done, len(plan.Versions), plan.Next, before) {
		return result, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	return result, nil
}

func validMVCCPlanStartCursor(pos exportCursorPosition) bool {
	return !pos.hasKey || (pos.logical && pos.tag == exportCursorTagEmitted)
}

func validMVCCPlanNextCursor(done bool, rows int, next []byte, pos exportCursorPosition) bool {
	if done {
		return len(next) == 0
	}
	return rows != 0 && bytes.Equal(next, pebbleMemComparableKeys.encodeExportCursor(pos.key, pos.commitTS, exportCursorTagEmitted))
}

func checkMVCCCleanupVersion(opts CleanupVersionsOptions, hold MVCCHistoryHold, row MVCCCleanupVersion,
	before exportCursorPosition, bytesRemaining uint64,
) error {
	if !validMVCCCleanupVersion(hold, row, before, bytesRemaining) {
		return errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	if opts.OnlineGuard != nil {
		for _, session := range opts.OnlineGuard.Sessions {
			if opts.OnlineGuard.Intersects(row.Key, session) {
				return errors.WithStack(ErrOnlineMigrationSealed)
			}
		}
	}
	return nil
}

func validMVCCCleanupVersion(hold MVCCHistoryHold, row MVCCCleanupVersion, before exportCursorPosition, bytesRemaining uint64) bool {
	return row.AnchorTS > row.CommitTS && row.AnchorTS <= hold.Floor && row.Bytes <= bytesRemaining &&
		row.Bytes >= versionExportSize(row.Key, 0) && !beforeScanStart(row.Key, hold.Start) && !pastScanEnd(row.Key, hold.End) &&
		afterMVCCPromotionCursor(MVCCPromotionVersion{Key: row.Key, CommitTS: row.CommitTS}, before)
}

func (s *pebbleStore) commitMVCCCleanupPlan(ctx context.Context, index uint64, state mvccHistoryState, plan MVCCCleanupPlan) error {
	it, err := s.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer it.Close()
	batch := s.db.NewBatch()
	defer batch.Close()
	for _, row := range plan.Versions {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := s.stageMVCCCleanupVersion(it, batch, plan.Hold.Floor, row); err != nil {
			return err
		}
	}
	state.Cursor, state.Done = plan.Next, plan.Done
	if err := s.stageOnlineMetadataBatch(batch, mvccHistoryHoldKey, state); err != nil {
		return err
	}
	if err := setPebbleUint64InBatch(batch, s.keys.meta(metaAppliedIndexBytes), index); err != nil {
		return err
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}

func (s *pebbleStore) stageMVCCCleanupVersion(it *pebble.Iterator, batch *pebble.Batch, floor uint64, row MVCCCleanupVersion) error {
	if !s.seekLogicalVersion(it, row.Key, floor) {
		return errors.Join(errors.New("confirmed MVCC cleanup anchor is missing"), it.Error())
	}
	anchorTS, _ := s.keys.exactVersion(it.Key(), row.Key)
	anchor, err := s.decodeExportedPebbleVersion(it, row.Key, anchorTS, 0)
	if err != nil {
		return err
	}
	if anchorTS != row.AnchorTS || MVCCPromotionDigest(anchor) != row.AnchorDigest {
		return errors.New("confirmed MVCC cleanup anchor differs from the retained version")
	}
	point := s.keys.point(row.Key, row.CommitTS)
	if !it.SeekGE(point) || !bytes.Equal(it.Key(), point) {
		return errors.WithStack(it.Error()) // Local GC already removed this redundant version.
	}
	old, err := s.decodeExportedPebbleVersion(it, row.Key, row.CommitTS, 0)
	if err != nil {
		return err
	}
	if MVCCPromotionDigest(old) != row.Digest || versionExportSize(old.Key, len(old.Value)) != row.Bytes {
		return errors.New("confirmed MVCC cleanup version differs from the local row")
	}
	return errors.WithStack(batch.Delete(point, nil))
}
