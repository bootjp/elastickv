package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var ErrStaleMVCCPromotionPlan = errors.New("MVCC promotion plan differs from the current replicated job")

type MVCCPromotionVersion struct {
	Key, TargetKey []byte
	CommitTS       uint64
	Digest         [sha256.Size]byte
}

type MVCCPromotionPlan struct {
	Source   MigrationCaptureIdentity
	Before   []byte
	Next     []byte
	Done     bool
	Versions []MVCCPromotionVersion
	Hold     *MVCCHistoryHold `json:",omitempty"`
}

type ExactMVCCPromoter interface {
	ApplyMVCCPromotionPlan(context.Context, PromoteVersionsOptions, MVCCPromotionPlan) (PromoteVersionsResult, error)
}

type MVCCPromotionPlanner interface {
	PlanMVCCPromotion(context.Context, PromoteVersionsOptions, MVCCHistoryHold) (MVCCPromotionPlan, error)
}

func (s *pebbleStore) PlanMVCCPromotion(ctx context.Context, opts PromoteVersionsOptions, hold MVCCHistoryHold) (MVCCPromotionPlan, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return MVCCPromotionPlan{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCPromotionPlan{}, err
	}

	target, err := s.mvccPromotionTarget(opts.JobID)
	if err != nil {
		return MVCCPromotionPlan{}, err
	}
	plan := MVCCPromotionPlan{Source: target.Source.Identity, Hold: &hold}
	if err := s.verifyPromotionHistoryHold(opts, plan); err != nil {
		return plan, err
	}
	if err := CheckMigrationPromotion(opts.JobID); err != nil {
		return plan, err
	}
	state, _, err := s.pebblePromotionStateAndCursor(opts)
	if err != nil {
		return plan, err
	}
	plan.Before = state.Cursor
	if state.Done {
		plan.Done = true
		return plan, nil
	}
	return s.collectMVCCPromotionPlan(ctx, opts, plan)
}

func (s *pebbleStore) collectMVCCPromotionPlan(ctx context.Context, opts PromoteVersionsOptions, plan MVCCPromotionPlan) (MVCCPromotionPlan, error) {
	hold := *plan.Hold
	bounds := historyPlanBounds{maxRows: opts.MaxVersions, maxBytes: opts.MaxBytes, maxScan: opts.MaxScannedBytes}
	position, err := decodeExportCursor(plan.Before)
	if err != nil {
		return plan, err
	}
	plan.Done, err = s.walkHistoryVersions(ctx, opts.StartKey, opts.EndKey, plan.Before, &bounds,
		func(row MVCCVersion) (bool, bool, error) {
			anchor := row.CommitTS <= hold.Floor
			if anchor && promotedHistoryAnchor(position, hold.Floor, row.Key) {
				return true, false, nil // This key's anchor was promoted by the previous page.
			}
			target, ok := opts.TargetKey(row.Key)
			if !ok {
				return false, false, errors.WithStack(ErrInvalidImportVersion)
			}
			added, err := bounds.add(row)
			if added {
				plan.Versions = append(plan.Versions, MVCCPromotionVersion{Key: row.Key, TargetKey: target,
					CommitTS: row.CommitTS, Digest: MVCCPromotionDigest(row)})
			}
			return anchor, !added, err
		})
	if !plan.Done {
		plan.Next = bounds.next
	}
	return plan, err
}

func promotedHistoryAnchor(position exportCursorPosition, floor uint64, key []byte) bool {
	return position.hasKey && position.commitTS <= floor && bytes.Equal(position.key, key)
}

// A target hold uses the local group ID and the source job's remaining
// identity fields. Its range covers the private staged keys.
func (s *pebbleStore) verifyPromotionHistoryHold(opts PromoteVersionsOptions, plan MVCCPromotionPlan) error {
	if plan.Hold == nil {
		return nil // Existing exact plans in the log used sealed target authority only.
	}
	hold := *plan.Hold
	source := plan.Source
	source.SourceGroupID = hold.Source.SourceGroupID
	current, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return err
	}
	if !exists || current.Hold.Floor == 0 || current.Hold.Floor != hold.Floor ||
		!current.Hold.samePreparation(hold) || hold.Source != source ||
		!mvccPromotionRangeHeld(opts, hold) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	return nil
}

func mvccPromotionRangeHeld(opts PromoteVersionsOptions, hold MVCCHistoryHold) bool {
	return !beforeScanStart(opts.StartKey, hold.Start) &&
		(hold.End == nil || (opts.EndKey != nil && bytes.Compare(opts.EndKey, hold.End) <= 0))
}

// MVCCPromotionDigest covers the logical version and is independent of the
// physical key, authenticated envelope and Pebble value compression.
func MVCCPromotionDigest(version MVCCVersion) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/mvcc/promotion-version/v1\x00"))
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, lenAsUint64(len(version.Key))))
	_, _ = h.Write(version.Key)
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, version.CommitTS))
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, version.ExpireAt))
	flag := byte(0)
	if version.Tombstone {
		flag = 1
	}
	_, _ = h.Write([]byte{flag})
	_, _ = h.Write(version.Value)
	return [sha256.Size]byte(h.Sum(nil))
}

func (s *pebbleStore) ApplyMVCCPromotionPlan(ctx context.Context, opts PromoteVersionsOptions, plan MVCCPromotionPlan) (PromoteVersionsResult, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	unlock := s.lockPromotionRetirement()
	defer unlock()
	if s.db == nil {
		return PromoteVersionsResult{}, s.unavailableDBError()
	}

	if err := s.validateMVCCPromotionAuthority(opts, plan); err != nil {
		return PromoteVersionsResult{}, err
	}
	if err := CheckMigrationPromotion(opts.JobID); err != nil {
		return PromoteVersionsResult{}, err
	}
	return s.applyMVCCPromotionPlanLocked(ctx, opts, plan)
}

func (s *pebbleStore) applyMVCCPromotionPlanLocked(ctx context.Context, opts PromoteVersionsOptions, plan MVCCPromotionPlan) (PromoteVersionsResult, error) {
	state, _, replayed, err := s.pebblePromotionProgress(opts)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	if replayed {
		return replayedPromotionResult(state), nil
	}
	if !validMVCCPromotionProgress(state.Cursor, state.Done, plan) {
		return PromoteVersionsResult{}, errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	if state.Done {
		return s.finishCompletedPebblePromotion(opts, state, pebble.Sync)
	}
	rows, bytesRead, err := s.readMVCCPromotionPlan(ctx, opts, plan)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	toPromote, promoted, err := promotedVersionsFromStaged(opts, rows)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	exported := ExportVersionsResult{NextCursor: plan.Next, Done: plan.Done, ScannedBytes: bytesRead}
	promotion, err := s.versionRetirement.planPromotionWrites(opts, exported, toPromote, promoted, s.lookupLogicalMigrationHead)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	result, update := finishPromotionResult(opts, state, exported, promoted)
	return s.finishPebblePromotion(opts.OnlineGuard, promotion.versions, promotion.writes, opts.JobID, update,
		result, opts.AppliedIndex, result.MaxPromotedTS, pebble.Sync, promotion.epoch)
}

func (s *pebbleStore) lookupLogicalMigrationHead(key []byte, ts uint64) (VersionedValue, bool, error) {
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return VersionedValue{}, false, errors.WithStack(err)
	}
	defer iter.Close()
	head, found, err := s.logicalLatestCommitTS(iter, key)
	if err != nil || !found || head != ts {
		return VersionedValue{}, false, err
	}
	data, err := iter.ValueAndErr()
	if err != nil {
		return VersionedValue{}, false, errors.WithStack(err)
	}
	version, err := s.decodeMigrationVersion(iter.Key(), ts, data)
	return version, err == nil, err
}

func (s *pebbleStore) validateMVCCPromotionAuthority(opts PromoteVersionsOptions, plan MVCCPromotionPlan) error {
	if !s.usesLogicalMVCCRules() || !validMVCCPromotionPlan(opts, plan) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	target, err := s.mvccPromotionTarget(opts.JobID)
	if err != nil {
		return err
	}
	if target.Source.Identity != plan.Source {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	if err := s.verifyPromotionHistoryHold(opts, plan); err != nil {
		return err
	}
	return verifyMVCCPromotionCursor(plan, opts)
}

func (s *pebbleStore) mvccPromotionTarget(jobID uint64) (OnlineMigrationTarget, error) {
	var target OnlineMigrationTarget
	if err := s.checkMigrationNotRetiredLocked(jobID); err != nil {
		return target, err
	}
	err := s.readOnlineMetadataLocked(onlineMigrationKey("target", jobID, 0), &target)
	if errors.Is(err, ErrKeyNotFound) {
		return target, errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	if err != nil {
		return target, err
	}
	if !target.Ready || !target.Source.Sealed || target.Closed {
		return target, errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	return target, nil
}

func validMVCCPromotionPlan(opts PromoteVersionsOptions, plan MVCCPromotionPlan) bool {
	return opts.AppliedIndex != 0 && opts.JobID != 0 && plan.Source.JobID == opts.JobID &&
		opts.TargetKey != nil && opts.MaxVersions > 0 && len(plan.Versions) <= opts.MaxVersions &&
		(plan.Hold == nil || opts.AppliedIndex > plan.Hold.PrepareIndex)
}

func verifyMVCCPromotionCursor(plan MVCCPromotionPlan, opts PromoteVersionsOptions) error {
	before, err := decodeMVCCHistoryCursor(plan.Before)
	if err != nil {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	for _, row := range plan.Versions {
		if !validMVCCPromotionCursorRow(opts, row, before) ||
			(plan.Hold != nil && promotedHistoryAnchor(before, plan.Hold.Floor, row.Key)) {
			return errors.WithStack(ErrStaleMVCCPromotionPlan)
		}
		before = exportCursorPosition{key: row.Key, commitTS: row.CommitTS, hasKey: true}
	}
	if !validMVCCPlanNextCursor(plan.Done, len(plan.Versions), plan.Next, before) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	return nil
}

func validMVCCPromotionCursorRow(opts PromoteVersionsOptions, row MVCCPromotionVersion, before exportCursorPosition) bool {
	target, ok := opts.TargetKey(row.Key)
	return ok && bytes.Equal(target, row.TargetKey) && !beforeScanStart(row.Key, opts.StartKey) &&
		!pastScanEnd(row.Key, opts.EndKey) && afterMVCCPromotionCursor(row, before)
}

func afterMVCCPromotionCursor(row MVCCPromotionVersion, pos exportCursorPosition) bool {
	if row.CommitTS == 0 {
		return false
	}
	order := bytes.Compare(row.Key, pos.key)
	return !pos.hasKey || order > 0 || (order == 0 && row.CommitTS < pos.commitTS)
}

func (s *pebbleStore) readMVCCPromotionPlan(ctx context.Context, opts PromoteVersionsOptions, plan MVCCPromotionPlan) ([]MVCCVersion, uint64, error) {
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	defer iter.Close()
	rows := make([]MVCCVersion, 0, len(plan.Versions))
	var size uint64
	for _, ref := range plan.Versions {
		if err := ctx.Err(); err != nil {
			return nil, 0, errors.WithStack(err)
		}
		row, err := s.readMVCCPromotionVersion(iter, ref)
		if err != nil {
			return nil, 0, err
		}
		if err := s.verifyPlannedPromotionAnchor(iter, row, plan.Hold); err != nil {
			return nil, 0, err
		}
		size += versionExportSize(row.Key, len(row.Value))
		if opts.MaxBytes != 0 && size > opts.MaxBytes {
			return nil, 0, errors.WithStack(ErrStaleMVCCPromotionPlan)
		}
		rows = append(rows, row)
	}
	return rows, size, nil
}

func (s *pebbleStore) verifyPlannedPromotionAnchor(iter *pebble.Iterator, row MVCCVersion, hold *MVCCHistoryHold) error {
	if hold == nil || row.CommitTS > hold.Floor {
		return nil
	}
	if !s.seekLogicalVersion(iter, row.Key, hold.Floor) {
		return errors.Join(errors.New("committed MVCC promotion anchor is missing"), iter.Error())
	}
	ts, _ := s.keys.exactVersion(iter.Key(), row.Key)
	if ts != row.CommitTS {
		return errors.New("committed MVCC promotion anchor differs from the retained version")
	}
	return nil
}

func (s *pebbleStore) readMVCCPromotionVersion(iter *pebble.Iterator, ref MVCCPromotionVersion) (MVCCVersion, error) {
	if !iter.SeekGE(s.keys.point(ref.Key, ref.CommitTS)) {
		return MVCCVersion{}, errors.Join(errors.New("committed MVCC promotion version is missing"), iter.Error())
	}
	ts, exact := s.keys.exactVersion(iter.Key(), ref.Key)
	if !exact || ts != ref.CommitTS {
		return MVCCVersion{}, errors.New("committed MVCC promotion version is missing")
	}
	row, err := s.decodeExportedPebbleVersion(iter, ref.Key, ts, 0)
	if err != nil {
		return MVCCVersion{}, err
	}
	if MVCCPromotionDigest(row) != ref.Digest {
		return MVCCVersion{}, errors.New("committed MVCC promotion version digest differs")
	}
	return row, nil
}

func validMVCCPromotionProgress(cursor []byte, done bool, plan MVCCPromotionPlan) bool {
	return bytes.Equal(cursor, plan.Before) && (!done || (plan.Hold != nil && plan.Done && len(plan.Versions) == 0))
}
