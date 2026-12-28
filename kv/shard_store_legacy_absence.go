package kv

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
)

const legacyAbsenceScanBudget = 64 << 10
const legacyAbsenceTxnBudget = 64

// retiredLegacyReadAbsent checks for absence on a retired source at the
// requested snapshot. It handles only a compatibility fallback after the
// ordinary read rejected the former owner. Any row, pending lock or intent, incomplete
// scan, or missing evidence leaves the original rejection in place.
func (s *ShardStore) retiredLegacyReadAbsent(ctx context.Context, source distribution.Route,
	logicalKey, start, end []byte, ts, version uint64,
) bool {
	if !validLegacyAbsenceSnapshot(ts, version) {
		return false
	}
	g, _ := s.groupForID(source.GroupID)
	engine := engineForGroup(g)
	if engine == nil {
		return false
	}
	probe, ok := g.Store.(store.MigrationServingProbe)
	if !ok {
		return false
	}
	fence, ready := leaseReadFenceStart(engine)
	if !ready || !fence.present || !waitForAppliedLeaseRead(ctx, g) {
		return false
	}
	return probe.ProbeMigrationServing(func(view store.MigrationServingState) bool {
		return s.retiredLegacySource(ctx, view, source, logicalKey, ts, version)
	}, func() bool {
		return !g.generationPolicyPresent(ctx) && legacyPhysicalRowsAbsent(ctx, g.Store, start, end, ts)
	}) && leaseReadFenceValid(engine, fence) && s.ReadRouteVersion() == version
}

func validLegacyAbsenceSnapshot(ts, version uint64) bool {
	return ts > 0 && ts < math.MaxUint64 && version > 0
}

func waitForAppliedLeaseRead(ctx context.Context, g *ShardGroup) bool {
	idx, err := groupLeaseRead(ctx, g, nil)
	return err == nil && idx != 0 && waitForLocalAppliedIndex(ctx, g, idx) == nil
}

func (s *ShardStore) retiredLegacySource(ctx context.Context, view store.MigrationServingState, source distribution.Route, key []byte, ts, version uint64) bool {
	if routeHasStagedVisibility(source) {
		return false
	}
	owner, current, ok := s.engine.GetRouteWithVersion(key)
	if !ok || current != version || !legacyAbsenceOwnerAt(owner, ts) {
		return false
	}
	proof, ok := s.retiredLegacyAdmissionProof(ctx, view, key)
	return ok && completedLegacySourceProof(proof, source.GroupID, owner)
}

func legacyAbsenceOwnerAt(owner distribution.Route, ts uint64) bool {
	return owner.State == distribution.RouteStateActive && !routeHasStagedVisibility(owner) &&
		owner.MinWriteTSExclusive != 0 && ts >= owner.MinWriteTSExclusive
}

func (s *ShardStore) retiredLegacyAdmissionProof(ctx context.Context, view store.MigrationServingState, key []byte) (migrationAdmissionProof, bool) {
	if s.verifyMigrationServingReadFloor(ctx, view) != nil {
		return migrationAdmissionProof{}, false
	}
	end := nextScanCursor(key)
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{key, end})
	if err != nil || len(proofs) != 1 || legacyReadinessIntersects(view.Readiness, key, end) {
		return migrationAdmissionProof{}, false
	}
	return proofs[0], true
}

func legacyReadinessIntersects(states []store.TargetStagedReadinessState, start, end []byte) bool {
	for _, state := range states {
		if routeRangeIntersects(start, end, state.RouteStart, state.RouteEnd) {
			return true
		}
	}
	return false
}

func completedLegacySourceProof(proof migrationAdmissionProof, groupID uint64, owner distribution.Route) bool {
	state := proof.MigrationOwnershipState
	if proof.partition != nil || state.Role != store.MigrationNonOwner || state.Staged ||
		state.LocalGroupID != groupID || state.LocalGroupID == state.OwnerGroupID ||
		!legacyProofMatchesOwner(state, owner) {
		return false
	}
	return store.MigrationOwnershipHasSourceClear(state)
}

func legacyProofMatchesOwner(state store.MigrationOwnershipState, owner distribution.Route) bool {
	return state.OwnerGroupID == owner.GroupID && state.RouteID == owner.RouteID &&
		state.MinWriteTSExclusive == owner.MinWriteTSExclusive &&
		bytes.Equal(state.RouteStart, owner.Start) && bytes.Equal(state.RouteEnd, owner.End)
}

func legacyPhysicalRowsAbsent(ctx context.Context, st store.MVCCStore, start, end []byte, ts uint64) bool {
	if len(start) == 0 || len(end) == 0 || bytes.Compare(start, end) >= 0 {
		return false
	}
	scanner, ok := store.AsPhysicalLimitScanner(st)
	if !ok {
		return false
	}
	lockStart, lockEnd := txnLockScanBounds(start, end)
	return legacyTxnRowsAbsent(ctx, scanner, lockStart, lockEnd, ts) &&
		legacyTxnRowsAbsent(ctx, scanner, txnIntentKey(start), txnIntentKey(end), ts) &&
		legacyCommittedRowsAbsent(ctx, st, start, end, ts)
}

func legacyCommittedRowsAbsent(ctx context.Context, st store.MVCCStore, start, end []byte, ts uint64) bool {
	result, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
		StartKey: start, EndKey: end, MaxCommitTSInclusive: ts, ReadTS: ts,
		MaxVersions: 1, MaxScannedBytes: legacyAbsenceScanBudget,
	})
	return err == nil && result.Done && len(result.Versions) == 0
}

func legacyTxnRowsAbsent(ctx context.Context, scanner store.PhysicalLimitScanner, start, end []byte, ts uint64) bool {
	rows, limited, err := scanner.ScanAtPhysicalLimit(ctx, start, end, 1, legacyAbsenceTxnBudget, ts)
	return err == nil && !limited && len(rows) == 0
}

func (s *ShardStore) retiredLegacyPointAbsent(ctx context.Context, err error, routeIndex int, source distribution.Route,
	key []byte, ts, version uint64,
) bool {
	return routeIndex > 0 && errors.Is(err, ErrRouteCutoverPending) &&
		!isTxnInternalKey(key) && legacyPointRouteKey(key) != nil &&
		s.retiredLegacyReadAbsent(ctx, source, routeKey(key), key, nextScanCursor(key), ts, version)
}

func (s *ShardStore) retiredLegacyScanAbsent(ctx context.Context, err error, plan scanRouteOwnerFilterPlan,
	source distribution.Route, start, end []byte, ts, version uint64,
) bool {
	if !plan.allowLegacyAbsence || !errors.Is(err, ErrRouteCutoverPending) {
		return false
	}
	key, _, exact, ok := redisWideColumnScanRouteRange(start, end)
	if !ok || !exact || !redisWideColumnCanonicalizableScan(start) {
		return false
	}
	// The physical compatibility route is selected independently of the
	// logical route. A rejection from the logical owner must propagate.
	raw, current, ok := s.engine.GetRouteWithVersion(start)
	return ok && current == version && raw.GroupID == source.GroupID &&
		s.retiredLegacyReadAbsent(ctx, source, key, start, end, ts, version)
}
