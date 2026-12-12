package store

import (
	"bytes"
	"context"
	"math"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

var (
	ErrStaleMVCCCleanupPlan     = errors.New("MVCC deletion plan is outside its confirmed history hold")
	errMissingMVCCCleanupAnchor = errors.New("confirmed MVCC cleanup anchor is missing")
)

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
	Scope        []byte `json:",omitempty"`
}

type ExactMVCCCleaner interface {
	ApplyMVCCCleanupPlan(context.Context, CleanupVersionsOptions, MVCCCleanupPlan) (CleanupVersionsResult, error)
}

type MVCCCleanupPlanner interface {
	PlanMVCCCleanup(context.Context, CleanupVersionsOptions, MVCCHistoryHold, []byte) (MVCCCleanupPlan, error)
}

func (s *pebbleStore) PlanMVCCCleanup(ctx context.Context, opts CleanupVersionsOptions, hold MVCCHistoryHold, scope []byte) (MVCCCleanupPlan, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return MVCCCleanupPlan{}, err
	}

	plan := MVCCCleanupPlan{Hold: hold, Scope: scope}
	if err := s.requireOpenDBLocked(); err != nil {
		return plan, err
	}
	state, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return plan, err
	}
	if !exists || !matchesMVCCCleanupHold(state, opts, plan) || !validMVCCHistoryCleanupRange(opts, hold) {
		return plan, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return plan, err
	}
	if err := ValidateMVCCHistoryCursorForRange(opts.Cursor, opts.StartKey, opts.EndKey); err != nil {
		return plan, err
	}
	plan.Before = state.Cursor
	plan.Done = state.Done
	if plan.Done {
		return plan, nil
	}
	return s.collectMVCCCleanupPlan(ctx, opts, plan)
}

func (s *pebbleStore) collectMVCCCleanupPlan(ctx context.Context, opts CleanupVersionsOptions, plan MVCCCleanupPlan) (MVCCCleanupPlan, error) {
	hold := plan.Hold
	bounds := historyPlanBounds{maxRows: opts.MaxVersions, maxBytes: opts.MaxBytes, maxScan: opts.MaxScannedBytes}
	anchors, err := s.db.NewIter(nil)
	if err != nil {
		return plan, errors.WithStack(err)
	}
	defer anchors.Close()

	var anchor MVCCVersion
	plan.Done, err = s.walkHistoryVersions(ctx, opts.StartKey, opts.EndKey, plan.Before, &bounds,
		func(row MVCCVersion) (bool, bool, error) {
			if !eligibleMVCCHistoryCleanupRow(opts, hold.Floor, row) {
				return false, false, nil
			}
			if !bytes.Equal(anchor.Key, row.Key) || anchor.CommitTS == 0 {
				var err error
				anchor, err = s.readMVCCHistoryCleanupAnchor(anchors, row.Key, hold.Floor)
				if err != nil {
					return false, false, err
				}
			}
			if row.CommitTS >= anchor.CommitTS {
				return false, false, nil
			}
			added, err := bounds.add(row)
			if added {
				plan.Versions = append(plan.Versions, MVCCCleanupVersion{Key: row.Key, CommitTS: row.CommitTS,
					Digest: MVCCPromotionDigest(row), AnchorTS: anchor.CommitTS, AnchorDigest: MVCCPromotionDigest(anchor),
					Bytes: versionExportSize(row.Key, len(row.Value))})
			}
			return false, !added, err
		})
	if !plan.Done {
		plan.Next = bounds.next
	}
	return plan, err
}

func eligibleMVCCHistoryCleanupRow(opts CleanupVersionsOptions, floor uint64, row MVCCVersion) bool {
	return row.CommitTS < floor && mvccCleanupCandidate(opts, row.Key, row.CommitTS) && opts.AcceptVersion(row.Key, row.Value)
}

func (s *pebbleStore) readMVCCHistoryCleanupAnchor(it *pebble.Iterator, key []byte, floor uint64) (MVCCVersion, error) {
	if !s.seekLogicalVersion(it, key, floor) {
		if err := it.Error(); err != nil {
			return MVCCVersion{}, errors.WithStack(err)
		}
		return MVCCVersion{}, errors.WithStack(errMissingMVCCCleanupAnchor)
	}
	ts, _ := s.keys.exactVersion(it.Key(), key)
	return s.decodeExportedPebbleVersion(it, key, ts, 0)
}

func validMVCCHistoryCleanupRange(opts CleanupVersionsOptions, hold MVCCHistoryHold) bool {
	return opts.AcceptVersion != nil && bytes.Equal(opts.StartKey, hold.Start) &&
		(opts.EndKey == nil) == (hold.End == nil) && bytes.Equal(opts.EndKey, hold.End)
}

func (s *pebbleStore) ApplyMVCCCleanupPlan(ctx context.Context, opts CleanupVersionsOptions, plan MVCCCleanupPlan) (CleanupVersionsResult, error) {
	if s.raftEntryScopeFrom(ctx) != nil {
		return CleanupVersionsResult{}, errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := s.lockMaintenance(); err != nil {
		return CleanupVersionsResult{}, err
	}
	defer s.maintenanceMu.Unlock()
	var result CleanupVersionsResult
	err := s.ApplyRaftEntry(ctx, opts.AppliedIndex, func(entry context.Context) error {
		scope := s.raftEntryScopeFrom(entry)
		page, err := s.stageExactCleanupPage(entry, scope, opts, plan)
		if err != nil {
			return err
		}
		if err := s.StageVersionRetirement(entry, *opts.Retirement); err != nil {
			return err
		}
		result = page
		return nil
	})
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	return result, nil
}

func (s *pebbleStore) stageExactCleanupPage(ctx context.Context, scope *raftEntryScope, opts CleanupVersionsOptions, plan MVCCCleanupPlan) (CleanupVersionsResult, error) {
	if err := s.lockOpenDB(); err != nil {
		return CleanupVersionsResult{}, err
	}
	defer s.dbMu.RUnlock()
	if s.db != scope.db {
		return CleanupVersionsResult{}, errors.WithStack(ErrRaftEntryStoreSwapped)
	}
	state, err := s.validateExactCleanupPageLocked(ctx, opts, plan)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	record := opts.Retirement
	export, err := s.versionRetirementFor(ctx).cleanupExportOptions(&opts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	result, err := checkMVCCHistoryCleanup(opts, plan)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if opts.Retirement.NoReclaim {
		result.DeletedRows, result.DeletedBytes = 0, 0
	}
	if err := s.stageMVCCCleanupPlan(ctx, scope.batch, opts, export.reclamation, state, plan); err != nil {
		return CleanupVersionsResult{}, err
	}
	scope.touched = true
	result.RetirementID = record.ID
	return result, nil
}

func (s *pebbleStore) validateExactCleanupPageLocked(ctx context.Context, opts CleanupVersionsOptions, plan MVCCCleanupPlan) (mvccHistoryState, error) {
	state, exists, err := s.readMVCCHistoryHold()
	if err != nil {
		return mvccHistoryState{}, err
	}
	if !exists || !validMVCCCleanupApply(state, opts, plan) {
		return mvccHistoryState{}, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	if err := s.checkCleanupJobLocked(ctx, opts); err != nil {
		return mvccHistoryState{}, err
	}
	record := opts.Retirement
	if record == nil || record.GroupID != plan.Hold.Source.SourceGroupID || record.ConfigurationIndex != plan.Hold.ConfigurationIndex ||
		!validMVCCHistoryCleanupRange(opts, plan.Hold) {
		return mvccHistoryState{}, errors.WithStack(ErrVersionRetirementConflict)
	}
	return state, nil
}

func matchesMVCCCleanupHold(state mvccHistoryState, opts CleanupVersionsOptions, plan MVCCCleanupPlan) bool {
	return state.Hold.Floor != 0 &&
		opts.JobID == plan.Hold.Source.JobID && plan.Hold.samePreparation(state.Hold) &&
		plan.Hold.Floor == state.Hold.Floor &&
		((!state.Done && len(state.Cursor) == 0 && len(state.Scope) == 0) || bytes.Equal(plan.Scope, state.Scope))
}

func validMVCCCleanupApply(state mvccHistoryState, opts CleanupVersionsOptions, plan MVCCCleanupPlan) bool {
	return matchesMVCCCleanupHold(state, opts, plan) && opts.AppliedIndex > plan.Hold.PrepareIndex &&
		bytes.Equal(plan.Before, state.Cursor) &&
		(!state.Done || (len(plan.Scope) != 0 && plan.Done && len(plan.Versions) == 0))
}

func validMVCCCleanupPlanBounds(opts CleanupVersionsOptions, plan MVCCCleanupPlan) bool {
	return opts.MaxVersions > 0 && len(plan.Versions) <= opts.MaxVersions &&
		(len(plan.Scope) == 0 || validMVCCHistoryCleanupRange(opts, plan.Hold))
}

func checkMVCCHistoryCleanup(opts CleanupVersionsOptions, plan MVCCCleanupPlan) (CleanupVersionsResult, error) {
	result := CleanupVersionsResult{NextCursor: bytes.Clone(plan.Next), Done: plan.Done}
	if !validMVCCCleanupPlanBounds(opts, plan) {
		return result, errors.WithStack(ErrStaleMVCCCleanupPlan)
	}
	before, err := decodeMVCCHistoryCursor(plan.Before)
	if err != nil {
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
	return !pos.hasKey || (pos.commitTS != 0 && pos.logical && pos.tag == exportCursorTagEmitted)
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
	if !validMVCCCleanupVersion(hold, row, before, bytesRemaining) ||
		!mvccCleanupCandidate(opts, row.Key, row.CommitTS) {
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

func mvccCleanupCandidate(opts CleanupVersionsOptions, key []byte, ts uint64) bool {
	return (!opts.ExcludeLegacyAliases || ExtractLegacyListUserKeyFromDelta(key) == nil) &&
		!bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix)) &&
		!shouldSkipMigrationExportKey(key) && (opts.MaxCommitTS == 0 || ts <= opts.MaxCommitTS)
}

func validMVCCCleanupVersion(hold MVCCHistoryHold, row MVCCCleanupVersion, before exportCursorPosition, bytesRemaining uint64) bool {
	return row.AnchorTS > row.CommitTS && row.AnchorTS <= hold.Floor && row.Bytes <= bytesRemaining &&
		row.Bytes >= versionExportSize(row.Key, 0) && !beforeScanStart(row.Key, hold.Start) && !pastScanEnd(row.Key, hold.End) &&
		afterMVCCPromotionCursor(MVCCPromotionVersion{Key: row.Key, CommitTS: row.CommitTS}, before)
}

func (s *pebbleStore) stageMVCCCleanupPlan(ctx context.Context, batch *pebble.Batch, opts CleanupVersionsOptions, reclamation *versionRetirementReclamation, state mvccHistoryState, plan MVCCCleanupPlan) error {
	it, err := s.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer it.Close()
	for _, row := range plan.Versions {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := s.stageMVCCCleanupVersion(it, batch, opts, reclamation, plan.Hold.Floor, row); err != nil {
			return err
		}
	}
	state.Cursor, state.Done, state.Scope = plan.Next, plan.Done, plan.Scope
	return s.stageOnlineMetadataBatch(batch, mvccHistoryHoldKey, state)
}

func (s *pebbleStore) stageMVCCCleanupVersion(it *pebble.Iterator, batch *pebble.Batch, opts CleanupVersionsOptions, reclamation *versionRetirementReclamation, floor uint64, row MVCCCleanupVersion) error {
	anchor, err := s.readMVCCHistoryCleanupAnchor(it, row.Key, floor)
	if errors.Is(err, errMissingMVCCCleanupAnchor) && reclaimableInternalRecordKey(row.Key) {
		// Atomic local reclamation can remove the entire retired record before
		// preparation. An empty history through the floor also proves that the
		// target is absent. If any version remains, verify the anchor as usual.
		return nil
	}
	if err != nil {
		return err
	}
	if anchor.CommitTS != row.AnchorTS || MVCCPromotionDigest(anchor) != row.AnchorDigest {
		return errors.New("confirmed MVCC cleanup anchor differs from the retained version")
	}
	return s.stageAnchoredCleanupVersion(it, batch, opts, reclamation, row)
}

func (s *pebbleStore) stageAnchoredCleanupVersion(it *pebble.Iterator, batch *pebble.Batch, opts CleanupVersionsOptions, reclamation *versionRetirementReclamation, row MVCCCleanupVersion) error {
	point := s.keys.point(row.Key, row.CommitTS)
	if !it.SeekGE(point) || !bytes.Equal(it.Key(), point) {
		return errors.WithStack(it.Error()) // Local GC already removed this redundant version.
	}
	old, err := s.decodeExportedPebbleVersion(it, row.Key, row.CommitTS, 0)
	if err != nil {
		return err
	}
	if err := verifyMVCCCleanupVersionBody(opts, row, old); err != nil {
		return err
	}
	if keep, err := reclamation.retain(old.adoptionEpoch); keep || err != nil {
		return err
	}
	if opts.Retirement.NoReclaim {
		return nil
	}
	return errors.WithStack(batch.Delete(point, nil))
}

func verifyMVCCCleanupVersionBody(opts CleanupVersionsOptions, row MVCCCleanupVersion, old MVCCVersion) error {
	if MVCCPromotionDigest(old) != row.Digest || versionExportSize(old.Key, len(old.Value)) != row.Bytes {
		return errors.New("confirmed MVCC cleanup version differs from the local row")
	}
	if opts.AcceptVersion != nil && !opts.AcceptVersion(old.Key, old.Value) {
		return errors.New("committed MVCC cleanup version does not match the request scope")
	}
	return nil
}
