package kv

import (
	"bytes"
	"context"
	"time"

	"github.com/cockroachdb/errors"
)

// ErrTimedMutationNotSubmitted is only returned before entering Dispatch.
var ErrTimedMutationNotSubmitted = errors.New("timed mutation not submitted")

// ReadFenceRange describes a half-open interval consulted by a mutation.
type ReadFenceRange struct {
	Start, End []byte
}

// TimedMutation uses the enclosing read request's original applied boundary.
// ReadRanges checks placement, including empty scans. The caller must supply
// the OCC point keys that protect range membership against concurrent changes.
type TimedMutation struct {
	Elems      []*Elem[OP]
	ReadKeys   [][]byte
	ReadRanges []ReadFenceRange
	// ValidBefore bounds the decision, not the latency of Raft apply.
	ValidBefore time.Time
}

// DispatchOnePhase binds the transaction to the one participant that served
// the snapshot. Another group's later watermark is not a valid OCC cut.
func (s TimedReadSnapshot) DispatchOnePhase(ctx context.Context, change TimedMutation) (*CoordinateResponse, error) {
	r := s.read.owner
	if r == nil || s.shards == nil {
		return nil, errors.Join(ErrTimedMutationNotSubmitted, ErrReadSnapshotScope)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.validateSnapshot(ctx, s.read); err != nil {
		return nil, errors.Join(ErrTimedMutationNotSubmitted, err)
	}
	op := &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true, ReadKeys: change.ReadKeys, Elems: change.Elems,
	}
	stamp, err := s.onePhaseStamp(ctx, op, change.ReadRanges)
	if err != nil {
		return nil, errors.Join(ErrTimedMutationNotSubmitted, err)
	}
	if err := s.validateDecision(ctx, change.ValidBefore); err != nil {
		return nil, errors.Join(ErrTimedMutationNotSubmitted, err)
	}
	op.StartTS = stamp.Timestamp()
	resp, err := DispatchWithLeaderIssuedCommitTS(stamp.WithDispatchVoucher(ctx), r.coord, op)
	if err != nil {
		return nil, err
	}
	if !validOnePhaseReceipt(resp, stamp) || r.validate(ctx) != nil {
		return nil, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return resp, nil
}

func validOnePhaseReceipt(resp *CoordinateResponse, stamp ReadTimestamp) bool {
	return resp != nil && resp.CommitIndex != 0 && resp.CommitTS > stamp.Timestamp()
}

// Check the final router decision before timestamp allocation or prewrite.
func matchesTimedParticipant(ctx context.Context, op *OperationGroup[OP], single bool, groups []uint64) bool {
	return op.timedGroupID == 0 ||
		(single && groups[0] == op.timedGroupID && ctx.Value(leaderIssuedCommitTSContextKey{}) == true)
}

func (s TimedReadSnapshot) validateDecision(ctx context.Context, before time.Time) error {
	now, err := LeaseReadTimeThrough(s.read.owner.coord, ctx)
	if err != nil {
		return err
	}
	if now.Before(s.Instant) || (!before.IsZero() && !now.Before(before)) {
		return errors.WithStack(ErrReadSnapshotScope)
	}
	if err := s.ValidateAllGroups(ctx); err != nil {
		return err
	}
	if s.shards.ReadFenceRouteVersion() != s.version {
		return errors.WithStack(ErrReadSnapshotScope)
	}
	return s.read.owner.validate(ctx)
}

func (s TimedReadSnapshot) onePhaseStamp(ctx context.Context, op *OperationGroup[OP], ranges []ReadFenceRange) (ReadTimestamp, error) {
	participants := s.pointParticipants(op)
	if len(op.Elems) == 0 || len(participants) != 1 || s.shards.ReadFenceRouteVersion() != s.version {
		return ReadTimestamp{}, errors.WithStack(ErrReadSnapshotScope)
	}
	for _, pos := range s.positions {
		if !participants[pos.group] || pos.group == 0 {
			continue
		}
		op.timedGroupID = pos.group
		if !s.onePhaseRoutes(op, ranges) {
			return ReadTimestamp{}, errors.WithStack(ErrReadSnapshotScope)
		}
		version, err := s.pinOnePhaseRoute(ctx, pos.group)
		if err != nil {
			return ReadTimestamp{}, err
		}
		op.ObservedRouteVersion = version
		floor := max(uint64(1), pos.timestamp)
		if floor == s.Timestamp() {
			return s.read.timestamp, nil
		}
		return BeginReadTimestampThrough(ctx, s.read.owner.coord, floor, "one-phase mutation")
	}
	return ReadTimestamp{}, errors.WithStack(ErrReadSnapshotScope)
}

func (s TimedReadSnapshot) pinOnePhaseRoute(ctx context.Context, groupID uint64) (uint64, error) {
	if s.version != 0 {
		return s.version, nil
	}
	// The generic encoder still maps zero to unpinned. The proposal gate
	// rechecks the configuration on the leader. With no attempt ID this
	// request cannot fall back to the legacy, unfenced command.
	if err := s.shards.groups[groupID].CheckTxnAttempt(ctx); err != nil {
		return 0, err
	}
	return ObservedRouteVersionZero, nil
}

// Canonical write routing alone misses legacy point and scan fallbacks.
func (s TimedReadSnapshot) onePhaseRoutes(op *OperationGroup[OP], ranges []ReadFenceRange) bool {
	for _, k := range op.ReadKeys {
		routes, version := s.shards.pointReadRoutesWithVersion(k)
		if version != s.version || len(routes) != 1 || routes[0].GroupID != op.timedGroupID {
			return false
		}
	}
	for _, span := range ranges {
		if bytes.Compare(span.Start, span.End) >= 0 {
			return false
		}
		targets := s.shards.ReadFenceTargetsForRange(span.Start, span.End)
		if len(targets) != 1 || targets[0].GroupID != op.timedGroupID {
			return false
		}
	}
	return s.shards.ReadFenceRouteVersion() == s.version
}
