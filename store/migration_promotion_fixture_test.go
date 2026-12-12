package store

import (
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

// The external FSM scope spy embeds this interface so committed cleanup
// dispatches to the real backend's replay method through the spy.
type PhysicalCleanupReplayerForTest interface {
	replayPhysicalCleanup(context.Context, CleanupVersionsOptions) (CleanupVersionsResult, error)
}

// Exercise historical job storage below public admission. Use the persisted
// cursor, planner and atomic commit so snapshots and retries see real pages.
func promotePageForTest(t *testing.T, st MVCCStore, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	t.Helper()
	require.NotZero(t, opts.JobID)
	switch s := st.(type) {
	case *mvccStore:
		s.applyMu.Lock()
		defer s.applyMu.Unlock()
		s.mtx.Lock()
		defer s.mtx.Unlock()
		return s.promoteMemoryVersionsLocked(t.Context(), opts)
	case *pebbleStore:
		return promotePebblePageForTest(t.Context(), s, opts, nil)
	default:
		t.Fatalf("unsupported promotion fixture store %T", st)
		return PromoteVersionsResult{}, nil
	}
}

func promotePebblePageForTest(ctx context.Context, s *pebbleStore, opts PromoteVersionsOptions, exact *MVCCPromotionPlan) (PromoteVersionsResult, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	unlock := s.lockPromotionRetirement()
	defer unlock()

	if exact == nil {
		return s.promotePebblePageLocked(ctx, opts)
	}
	if err := s.validateMVCCPromotionAuthority(opts, *exact); err != nil {
		return PromoteVersionsResult{}, err
	}
	return s.applyMVCCPromotionPlanLocked(ctx, opts, *exact)
}

func seedPromotionState(t *testing.T, st MVCCStore, job uint64, state PromotionState) {
	t.Helper()
	switch s := st.(type) {
	case *mvccStore:
		s.mtx.Lock()
		defer s.mtx.Unlock()
		s.migrationPromotions[job] = clonePromotionState(state)
	case *pebbleStore:
		s.applyMu.Lock()
		defer s.applyMu.Unlock()
		unlock := s.lockPromotionRetirement()
		defer unlock()
		batch := s.db.NewBatch()
		defer batch.Close()
		require.NoError(t, s.stagePebblePromotionState(batch, job, state))
		require.NoError(t, batch.Commit(pebble.Sync))
	default:
		t.Fatalf("unsupported promotion fixture store %T", st)
	}
}
