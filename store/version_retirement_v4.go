package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

// Only test builds implement this private interface. A future implementation
// must resolve the exact reference against preceding replicated state,
// including both participants' decision and its ordered invalidations.
type v4SourceRetirementAuthority interface {
	resolveSourceRetirement(context.Context, *pb.MigrationV4RetireSourceBracketRequest) (VersionRetirement, error)
}

type v4SourceRetirementStore interface {
	MVCCPointReader
	MigrationServingAdmissionReader
	stagePreparedVersionRetirement(context.Context, versionRetirementState, VersionRetirement) error
}

var errV4RetirementEntryUsed = errors.Wrap(ErrMigrationCleanupCutover, "source retirement requires a dedicated Raft entry")

func v4SourceRetirementScope(ctx context.Context) (v4SourceRetirementStore, versionRetirementState, error) {
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc.activeV4Scope() {
		// Explicit progress advances the memory overlay without setting touched.
		if sc.touched || sc.staged.controlAppliedIndex != sc.owner.controlAppliedIndex {
			return nil, versionRetirementState{}, sc.fail(errV4RetirementEntryUsed)
		}
		return sc.owner, sc.staged.versionRetirement, nil
	}
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc.activeV4Scope() {
		if sc.touched || sc.batch.Count() != 0 {
			return nil, versionRetirementState{}, sc.fail(errV4RetirementEntryUsed)
		}
		return sc.store, sc.store.versionRetirementFor(ctx), nil
	}
	return nil, versionRetirementState{}, errors.WithStack(ErrRaftControlScopeRequired)
}

func v4RetirementID(req *pb.MigrationV4RetireSourceBracketRequest) string {
	slot := fmt.Appendf(nil, "v4-source/%x/%d/%d/%d", req.SourceLineage, req.SourceGroupId, req.JobId, req.BracketId)
	digest := sha256.Sum256(slot)
	return hex.EncodeToString(digest[:])
}

func validV4RetirementRecord(record VersionRetirement) bool {
	if record.V4Request == nil {
		return true
	}
	var req pb.MigrationV4RetireSourceBracketRequest
	return pb.UnmarshalMigrationV4(record.V4Request, &req) == nil &&
		record.ID == v4RetirementID(&req) && record.JobID == req.JobId &&
		record.GroupID == req.SourceGroupId && record.Epoch != 0
}

func (selector VersionRetirementSelector) validV4Binding(record VersionRetirement) bool {
	if selector.CheckV4Record == nil {
		return record.V4Request == nil
	}
	return record.V4Request != nil && selector.CheckV4Record(record)
}

func recoverVersionRetirements(st v4SourceRetirementStore, data []byte, compiler VersionRetirementCompiler) (versionRetirementState, error) {
	state, err := decodeVersionRetirements(data, compiler)
	if err != nil {
		return versionRetirementState{}, err
	}
	if _, supported := st.(v4SourceRetirementAuthority); !supported {
		for _, entry := range state.records {
			if entry.record.V4Request != nil {
				return versionRetirementState{}, errors.WithStack(ErrMigrationCleanupCutover)
			}
		}
	}
	return state, nil
}

// StageV4SourceRetirement consumes the canonical payload in a dedicated
// indexed entry. A conflicting occupied slot consumes only progress. The
// caller must propagate errors to roll back the entry, including its index.
func StageV4SourceRetirement(ctx context.Context, index, group uint64, raw []byte) (*pb.MigrationV4RetireSourceBracketResult, bool, error) {
	var req pb.MigrationV4RetireSourceBracketRequest
	if err := pb.UnmarshalMigrationV4(raw, &req); err != nil {
		return nil, false, errors.WithStack(err)
	}
	st, state, err := v4SourceRetirementScope(ctx)
	if err != nil {
		return nil, false, err
	}
	authority, ok := st.(v4SourceRetirementAuthority)
	if !ok || group != req.SourceGroupId || state.adoptionEpoch == 0 {
		return nil, false, errors.WithStack(ErrMigrationCleanupCutover)
	}
	id := v4RetirementID(&req)
	if existing := state.retirementByID(id); existing != nil {
		return stageV4RetirementRetry(ctx, index, raw, existing.record)
	}
	result, err := stageFreshV4Retirement(ctx, st, state, authority, &req, raw, index)
	return result, false, err
}

func stageV4RetirementRetry(ctx context.Context, index uint64, raw []byte, record VersionRetirement) (*pb.MigrationV4RetireSourceBracketResult, bool, error) {
	replay, err := StageRaftEntryProgress(ctx, index)
	if err != nil {
		return nil, false, err
	}
	// A fresh retry or conflict has only an index to publish. Give it the
	// same sync boundary as the original control metadata transaction.
	if scope, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); scope != nil && !replay {
		scope.forceSync = true
	}
	if !bytes.Equal(raw, record.V4Request) {
		return nil, true, nil
	}
	return v4RetirementResult(record), false, nil
}

func stageFreshV4Retirement(ctx context.Context, st v4SourceRetirementStore, state versionRetirementState, authority v4SourceRetirementAuthority,
	req *pb.MigrationV4RetireSourceBracketRequest, raw []byte, index uint64,
) (*pb.MigrationV4RetireSourceBracketResult, error) {
	record, err := authority.resolveSourceRetirement(ctx, req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if record.JobID != req.JobId || record.GroupID != req.SourceGroupId || record.Epoch != 0 {
		return nil, errors.WithStack(ErrMigrationCleanupCutover)
	}
	record.ID, record.V4Request = v4RetirementID(req), raw
	if err := authorizeV4SourceRetirement(ctx, st, state, record); err != nil {
		return nil, err
	}
	state, record, err = prepareVersionRetirementEpoch(state, record)
	if err != nil {
		return nil, err
	}
	replay, err := StageRaftEntryProgress(ctx, index)
	if err != nil {
		return nil, err
	}
	if replay {
		return nil, errors.Wrap(ErrVersionRetirementConflict, "replayed index has no retirement result")
	}
	if err := st.stagePreparedVersionRetirement(ctx, state, record); err != nil {
		return nil, errors.WithStack(err)
	}
	return v4RetirementResult(record), nil
}

func v4RetirementResult(record VersionRetirement) *pb.MigrationV4RetireSourceBracketResult {
	return &pb.MigrationV4RetireSourceBracketResult{RetirementId: record.ID, Epoch: record.Epoch}
}

func authorizeV4SourceRetirement(ctx context.Context, st v4SourceRetirementStore, state versionRetirementState, record VersionRetirement) error {
	selector, err := compileVersionRetirement(state.compiler, record.Selector)
	if err != nil {
		return err
	}
	if selector.AuthorizeV4Source == nil {
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	session, err := ReadOnlineMigrationSession(ctx, st, record.JobID)
	if err == nil && !session.Closed {
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	view, err := st.MigrationServingAdmissionState(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	configuration, err := partitionConfiguration(st.GetAt(ctx, MigrationConfigurationIndexKey(), math.MaxUint64))
	if err != nil {
		return err
	}
	return errors.WithStack(selector.AuthorizeV4Source(view, configuration, record))
}
