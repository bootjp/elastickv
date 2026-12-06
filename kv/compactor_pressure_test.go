package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestFSMCompactorPressureBudget(t *testing.T) {
	t.Parallel()
	const follower = raftengine.StateFollower
	const leader = raftengine.StateLeader
	for _, tc := range []struct {
		name   string
		state  raftengine.State
		cpu    float64
		io     float64
		noIO   bool
		budget time.Duration
	}{
		{name: "idle leader", state: leader, budget: 500 * time.Millisecond},
		{name: "idle follower", state: follower, budget: 5 * time.Second},
		{name: "moderate leader CPU", state: leader, cpu: 5, budget: 250 * time.Millisecond},
		{name: "moderate leader IO", state: leader, io: 1.5, budget: 250 * time.Millisecond},
		{name: "leader blocked on CPU", state: leader, cpu: 10},
		{name: "leader blocked on IO", state: leader, io: 3},
		{name: "follower can run at leader limit", state: follower, cpu: 10, io: 3, budget: 5 * time.Second},
		{name: "moderate follower IO", state: follower, io: 5, budget: 2500 * time.Millisecond},
		{name: "follower blocked on CPU", state: follower, cpu: 25},
		{name: "follower blocked on IO", state: follower, io: 10},
		{name: "missing IO halves budget", state: leader, noIO: true, budget: 250 * time.Millisecond},
		{name: "known CPU still enforced", state: leader, cpu: 10, noIO: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := NewFSMCompactor(nil)
			c.readPressure = func() compactionPressure {
				return compactionPressure{
					cpu: pressureSignal{avg10: tc.cpu, valid: true},
					io:  pressureSignal{avg10: tc.io, valid: !tc.noIO},
				}
			}
			budget, allowed := c.compactionBudget(t.Context(), 1, raftengine.Status{State: tc.state})
			require.Equal(t, tc.budget > 0, allowed)
			require.Equal(t, tc.budget, budget)
		})
	}
}

func TestParseAndMergePressureAvg10(t *testing.T) {
	t.Parallel()
	var pressure pressureSignal
	mergePressure(&pressure, parsePressureAvg10("full avg10=42 avg60=0.00 avg300=0.00 total=0"))
	require.False(t, pressure.valid)
	mergePressure(&pressure, parsePressureAvg10("some avg10=0.00 avg60=40 avg300=2.00 total=0\nfull avg10=42"))
	require.Equal(t, pressureSignal{valid: true}, pressure)
	mergePressure(&pressure, parsePressureAvg10("some avg10=2.50 avg60=0.00 total=0"))
	mergePressure(&pressure, parsePressureAvg10("some avg10=1 avg60=0.00 total=0"))
	mergePressure(&pressure, parsePressureAvg10("some avg10=NaN"))
	mergePressure(&pressure, parsePressureAvg10("some avg10=101"))
	require.Equal(t, pressureSignal{avg10: 2.5, valid: true}, pressure)
}

func TestFSMCompactorRetriesDefaultTimeoutOnNextVisit(t *testing.T) {
	t.Parallel()
	st := &timeoutCompactionStore{deadlineCapturingStore: deadlineCapturingStore{lastCommitTS: 20}}
	c := NewFSMCompactor([]FSMCompactRuntime{{
		GroupID:      1,
		StatusReader: fakeRaftStatus{status: raftengine.Status{State: raftengine.StateLeader, NumPeers: 1}},
		Store:        st,
	}}, WithFSMCompactorLeaderTimeout(time.Millisecond))

	require.NoError(t, c.SyncOnce(t.Context()))
	require.Equal(t, 1, st.calls)
	require.NoError(t, c.SyncOnce(t.Context()))
	require.Equal(t, 2, st.calls)
}

func TestCompactionDeadlineOnlyPreservesCheckpointError(t *testing.T) {
	t.Parallel()
	require.True(t, compactionDeadlineOnly(errors.Join(context.DeadlineExceeded)))
	require.False(t, compactionDeadlineOnly(errors.Join(context.DeadlineExceeded, errors.New("checkpoint failed"))))
	require.False(t, compactionDeadlineOnly(context.Canceled))
}
