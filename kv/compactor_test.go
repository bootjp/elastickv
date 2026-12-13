package kv

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

type fakeRaftStatus struct {
	status raftengine.Status
}

func (f fakeRaftStatus) Status() raftengine.Status {
	return f.status
}

type deadlineCapturingStore struct {
	store.MVCCStore
	store.RetentionController

	lastCommitTS  uint64
	minRetainedTS uint64
	compactCalled bool
	compactErr    error
	compactMinTS  uint64
	hasDeadline   bool
	deadline      time.Time
}

func (s *deadlineCapturingStore) LastCommitTS() uint64 {
	return s.lastCommitTS
}

func (s *deadlineCapturingStore) MinRetainedTS() uint64 {
	return s.minRetainedTS
}

func (s *deadlineCapturingStore) SetMinRetainedTS(ts uint64) {
	s.minRetainedTS = ts
}

func (s *deadlineCapturingStore) Compact(ctx context.Context, minTS uint64) error {
	s.compactCalled = true
	s.compactMinTS = minTS
	s.deadline, s.hasDeadline = ctx.Deadline()
	return s.compactErr
}

type metricsCapturingStore struct {
	deadlineCapturingStore
	metrics *pebble.Metrics
}

func (s *metricsCapturingStore) Metrics() *pebble.Metrics {
	return s.metrics
}

type timeoutCompactionStore struct {
	deadlineCapturingStore
	calls int
}

func (s *timeoutCompactionStore) Compact(ctx context.Context, minTS uint64) error {
	s.calls++
	s.compactCalled = true
	s.compactMinTS = minTS
	s.deadline, s.hasDeadline = ctx.Deadline()
	<-ctx.Done()
	return ctx.Err()
}

func requireDeadlineWithin(t *testing.T, deadline time.Time, start time.Time, timeout time.Duration) {
	t.Helper()
	require.False(t, deadline.Before(start))
	require.LessOrEqual(t, deadline.Sub(start), timeout+50*time.Millisecond)
}

func TestFSMCompactorCompactsEligibleRuntime(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v30"), 30, 0))

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	_, err := st.GetAt(ctx, []byte("k"), 20)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)

	val, err := st.GetAt(ctx, []byte("k"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("v30"), val)
}

func TestFSMCompactorRespectsPinnedTimestamp(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v30"), 30, 0))

	tracker := NewActiveTimestampTracker()
	token := tracker.Pin(20)
	defer token.Release()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
			}},
			Store: st,
		}},
		WithFSMCompactorActiveTimestampTracker(tracker),
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	val, err := st.GetAt(ctx, []byte("k"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("v20"), val)
}

func TestBeginBackupBlocksCompactor(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v30"), 30, 0))

	tracker := NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))
	fsm, ok := NewKvFSMWithHLCAndTracker(st, NewHLC(), tracker, WithRouteHistory(nil, 1)).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, haltApplyOf(fsm.Apply(EncodeBackupPinEntry(BackupPinEntry{
		PinID: backupTrackerTestPinID(7), ReadTS: 20, Deadline: time.Now().Add(time.Hour),
	}))))

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State: raftengine.StateFollower, AppliedIndex: 10, CommitIndex: 10,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorActiveTimestampTracker(tracker),
	)
	require.NoError(t, compactor.SyncOnce(ctx))
	value, err := st.GetAt(ctx, []byte("k"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("v20"), value)
}

func TestFSMCompactorScopesBackupPinsByGroup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := map[uint64]store.MVCCStore{1: store.NewMVCCStore(), 2: store.NewMVCCStore()}
	for _, st := range stores {
		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v30"), 30, 0))
	}

	tracker := NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))
	require.NoError(t, tracker.PinWithDeadlineForGroup(
		backupTrackerTestPinID(1), 1, 20, time.Now().Add(time.Hour),
	))
	runtimes := make([]FSMCompactRuntime, 0, len(stores))
	for groupID, st := range stores {
		runtimes = append(runtimes, FSMCompactRuntime{
			GroupID: groupID,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State: raftengine.StateFollower, AppliedIndex: 10, CommitIndex: 10,
			}},
			Store: st,
		})
	}
	compactor := NewFSMCompactor(
		runtimes,
		WithFSMCompactorActiveTimestampTracker(tracker),
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	value, err := stores[1].GetAt(ctx, []byte("k"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("v20"), value)
	_, err = stores[2].GetAt(ctx, []byte("k"), 20)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)
}

func TestFSMCompactorSkipsLaggingRuntime(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   1,
				AppliedIndex: 9,
				CommitIndex:  10,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	val, err := st.GetAt(ctx, []byte("k"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("v10"), val)
}

func TestFSMCompactorRunsMultiPeerLeaderWithoutDefaultCooldown(t *testing.T) {
	t.Parallel()
	st := &deadlineCapturingStore{lastCommitTS: 20}
	ctx := context.Background()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateLeader,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.True(t, st.compactCalled)
}

func TestFSMCompactorCompactsMultiPeerLeaderRuntimeAfterCooldown(t *testing.T) {
	t.Parallel()
	st := &deadlineCapturingStore{lastCommitTS: 20}
	ctx := context.Background()
	leaderTimeout := 20 * time.Millisecond
	leaderCooldown := 5 * time.Millisecond

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateLeader,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Hour),
		WithFSMCompactorLeaderTimeout(leaderTimeout),
		WithFSMCompactorLeaderCooldown(leaderCooldown),
	)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.False(t, st.compactCalled)

	time.Sleep(leaderCooldown + 5*time.Millisecond)
	start := time.Now()
	require.NoError(t, compactor.SyncOnce(ctx))

	require.True(t, st.compactCalled)
	require.True(t, st.hasDeadline)
	requireDeadlineWithin(t, st.deadline, start, leaderTimeout)
}

func TestFSMCompactorCompactsMultiPeerFollowerRuntimeWithConfiguredTimeout(t *testing.T) {
	t.Parallel()
	st := &deadlineCapturingStore{lastCommitTS: 20}
	ctx := context.Background()
	configuredTimeout := 2 * time.Second
	start := time.Now()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(configuredTimeout),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	require.True(t, st.compactCalled)
	require.True(t, st.hasDeadline)
	requireDeadlineWithin(t, st.deadline, start, configuredTimeout)
	require.Greater(t, st.deadline.Sub(start), defaultFSMCompactorLeaderTimeout)
}

func TestFSMCompactorSkipsPebbleRuntimeUnderLSMBackpressure(t *testing.T) {
	t.Parallel()
	metrics := &pebble.Metrics{}
	metrics.Levels[0].Sublevels = defaultFSMCompactorMaxL0Sublevels
	st := &metricsCapturingStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: 20},
		metrics:                metrics,
	}
	ctx := context.Background()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Second),
	)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.False(t, st.compactCalled)
}

func TestFSMCompactorDefaultL0SublevelLimitMatchesPebbleStopWrites(t *testing.T) {
	t.Parallel()
	var opts pebble.Options
	opts.EnsureDefaults()
	require.Equal(t, defaultFSMCompactorMaxL0Sublevels, opts.L0StopWritesThreshold)
}

func TestFSMCompactorAllowsStableWideL0(t *testing.T) {
	t.Parallel()
	metrics := &pebble.Metrics{}
	metrics.Levels[0].Sublevels = 1
	metrics.Levels[0].TablesCount = defaultFSMCompactorMaxL0Files * 2
	metrics.Compact.EstimatedDebt = defaultFSMCompactorMaxLSMDebtBytes * 2
	st := &metricsCapturingStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: 20},
		metrics:                metrics,
	}
	ctx := context.Background()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Second),
	)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.True(t, st.compactCalled)
}

func TestFSMCompactorCompactsSingleNodeLeaderRuntimeWithShortTimeout(t *testing.T) {
	t.Parallel()
	st := &deadlineCapturingStore{lastCommitTS: 20}
	ctx := context.Background()
	leaderTimeout := 20 * time.Millisecond
	start := time.Now()

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateLeader,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     0,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Hour),
		WithFSMCompactorLeaderTimeout(leaderTimeout),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	require.True(t, st.compactCalled)
	require.True(t, st.hasDeadline)
	requireDeadlineWithin(t, st.deadline, start, leaderTimeout)
}

func TestFSMCompactorBacksOffLeaderRuntimeAfterTimeout(t *testing.T) {
	t.Parallel()
	st := &timeoutCompactionStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: 20},
	}
	ctx := context.Background()
	leaderTimeout := 5 * time.Millisecond

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateLeader,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Hour),
		WithFSMCompactorLeaderTimeout(leaderTimeout),
		WithFSMCompactorLeaderCooldown(0),
		WithFSMCompactorTimeoutBackoff(time.Hour),
	)

	require.Error(t, compactor.SyncOnce(ctx))
	require.True(t, st.hasDeadline)
	require.Equal(t, 1, st.calls)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.Equal(t, 1, st.calls)
}

func TestFSMCompactorResumesLeaderRuntimeAfterTimeoutBackoffExpires(t *testing.T) {
	t.Parallel()
	st := &timeoutCompactionStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: 20},
	}
	ctx := context.Background()
	leaderTimeout := 5 * time.Millisecond
	timeoutBackoff := 10 * time.Millisecond

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateLeader,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
				NumPeers:     1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
		WithFSMCompactorTimeout(time.Hour),
		WithFSMCompactorLeaderTimeout(leaderTimeout),
		WithFSMCompactorLeaderCooldown(0),
		WithFSMCompactorTimeoutBackoff(timeoutBackoff),
	)

	require.Error(t, compactor.SyncOnce(ctx))
	require.Equal(t, 1, st.calls)

	require.NoError(t, compactor.SyncOnce(ctx))
	require.Equal(t, 1, st.calls)

	time.Sleep(timeoutBackoff + 5*time.Millisecond)
	require.Error(t, compactor.SyncOnce(ctx))
	require.Equal(t, 2, st.calls)
}

func TestFSMCompactorCompactsEligiblePebbleRuntime(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "fsm-compactor-pebble-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	defer st.Close()

	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v30"), 30, 0))

	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				FSMPending:   0,
				AppliedIndex: 10,
				CommitIndex:  10,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(ctx))

	_, err = st.GetAt(ctx, []byte("k"), 20)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)

	val, err := st.GetAt(ctx, []byte("k"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("v30"), val)
}

type migrationPinnedCompactionStore struct {
	deadlineCapturingStore
	states []store.TargetStagedReadinessState
}

func (s *migrationPinnedCompactionStore) MigrationTargetReadinessStates(context.Context) ([]store.TargetStagedReadinessState, error) {
	return s.states, nil
}

func TestFSMCompactorRespectsMigrationRetentionPin(t *testing.T) {
	t.Parallel()

	st := &migrationPinnedCompactionStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: ^uint64(0)},
		states: []store.TargetStagedReadinessState{{
			JobID:               1,
			MigrationJobID:      1,
			MinWriteTSExclusive: 1,
			Armed:               true,
			RetentionPinTS:      42,
		}},
	}
	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				AppliedIndex: 1,
				CommitIndex:  1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(context.Background()))
	require.True(t, st.compactCalled)
	require.Equal(t, uint64(42), st.compactMinTS)
}

func TestFSMCompactorIgnoresDisarmedMigrationRetentionPin(t *testing.T) {
	t.Parallel()

	st := &migrationPinnedCompactionStore{
		deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: ^uint64(0)},
		states: []store.TargetStagedReadinessState{{
			JobID:               1,
			MigrationJobID:      1,
			MinWriteTSExclusive: 1,
			RetentionPinTS:      42,
		}},
	}
	compactor := NewFSMCompactor(
		[]FSMCompactRuntime{{
			GroupID: 1,
			StatusReader: fakeRaftStatus{status: raftengine.Status{
				State:        raftengine.StateFollower,
				AppliedIndex: 1,
				CommitIndex:  1,
			}},
			Store: st,
		}},
		WithFSMCompactorInterval(time.Hour),
		WithFSMCompactorRetentionWindow(time.Millisecond),
	)

	require.NoError(t, compactor.SyncOnce(context.Background()))
	require.True(t, st.compactCalled)
	require.Greater(t, st.compactMinTS, uint64(42))
}

type slicedCompactionStore struct {
	store.MVCCStore
	contexts []context.Context
	cancel   context.CancelFunc
}

func (s *slicedCompactionStore) CompactSlice(ctx context.Context, _ uint64) (bool, error) {
	s.contexts = append(s.contexts, ctx)
	if len(s.contexts) == 1 {
		if s.cancel != nil {
			s.cancel()
		}
		return false, nil
	}
	return true, nil
}

func TestCompactInSlicesSharesDeadline(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st := &slicedCompactionStore{}
	complete, err := compactInSlices(ctx, st, 10, func() bool { return true })
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []context.Context{ctx, ctx}, st.contexts)
}

func TestCompactInSlicesPausesForHistoryHold(t *testing.T) {
	st := &deadlineCapturingStore{compactErr: store.ErrMVCCHistoryHeld}
	complete, err := compactInSlices(t.Context(), st, 10, func() bool { return true })
	require.NoError(t, err)
	require.False(t, complete)
	require.True(t, st.compactCalled)
}

func TestCompactInSlicesStopsBetweenSlices(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := &slicedCompactionStore{cancel: cancel}
	complete, err := compactInSlices(ctx, st, 10, func() bool { return true })
	require.NoError(t, err)
	require.False(t, complete)
	require.Len(t, st.contexts, 1)
}

func TestCompactInSlicesYieldsWhenEligibilityChanges(t *testing.T) {
	t.Parallel()
	st := &slicedCompactionStore{}
	complete, err := compactInSlices(t.Context(), st, 10, func() bool {
		return len(st.contexts) == 0
	})
	require.NoError(t, err)
	require.False(t, complete)
	require.Len(t, st.contexts, 1)
}
