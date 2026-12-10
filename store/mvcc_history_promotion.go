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
}

type ExactMVCCPromoter interface {
	ApplyMVCCPromotionPlan(context.Context, PromoteVersionsOptions, MVCCPromotionPlan) (PromoteVersionsResult, error)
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
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	if err := s.validateMVCCPromotionAuthority(opts, plan); err != nil {
		return PromoteVersionsResult{}, err
	}
	state, _, err := s.pebblePromotionStateAndCursor(opts)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	if state.Done || !bytes.Equal(state.Cursor, plan.Before) {
		return PromoteVersionsResult{}, errors.WithStack(ErrStaleMVCCPromotionPlan)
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
	result, update := finishPromotionResult(opts, state, exported, promoted)
	return s.finishPebblePromotion(opts.OnlineGuard, toPromote, opts.JobID, update, result, opts.AppliedIndex, result.MaxPromotedTS, pebble.Sync)
}

func (s *pebbleStore) validateMVCCPromotionAuthority(opts PromoteVersionsOptions, plan MVCCPromotionPlan) error {
	if !s.usesLogicalMVCCRules() || !validMVCCPromotionPlan(opts, plan) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return err
	}
	var target OnlineMigrationTarget
	err := s.readOnlineMetadataLocked(onlineMigrationKey("target", opts.JobID, 0), &target)
	if errors.Is(err, ErrKeyNotFound) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	if err != nil {
		return err
	}
	if target.Source.Identity != plan.Source || !target.Ready || !target.Source.Sealed || target.Closed {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	return verifyMVCCPromotionCursor(plan, opts)
}

func validMVCCPromotionPlan(opts PromoteVersionsOptions, plan MVCCPromotionPlan) bool {
	return opts.AppliedIndex != 0 && opts.JobID != 0 && plan.Source.JobID == opts.JobID &&
		opts.TargetKey != nil && opts.MaxVersions > 0 && len(plan.Versions) <= opts.MaxVersions
}

func verifyMVCCPromotionCursor(plan MVCCPromotionPlan, opts PromoteVersionsOptions) error {
	before, err := decodeExportCursor(plan.Before)
	if err != nil || !validMVCCPlanStartCursor(before) {
		return errors.WithStack(ErrStaleMVCCPromotionPlan)
	}
	for _, row := range plan.Versions {
		if !validMVCCPromotionCursorRow(opts, row, before) {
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
		size += versionExportSize(row.Key, len(row.Value))
		if opts.MaxBytes != 0 && size > opts.MaxBytes {
			return nil, 0, errors.WithStack(ErrStaleMVCCPromotionPlan)
		}
		rows = append(rows, row)
	}
	return rows, size, nil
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
