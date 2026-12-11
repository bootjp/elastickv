package store

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLegacyRedisFenceCaptureAndExactVersions(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	opened, err := NewPebbleStore(path)
	require.NoError(t, err)
	old := []byte("!redis|txn-wide-set|old")
	unknown := []byte("!redis|txn-wide-list|foreign-value")
	marked := []byte("!redis|txn-wide-zset|marked")
	alias := append(append([]byte(nil), old...), 0, 0, 0, 0, 0, 0, 0, 0)
	require.NoError(t, opened.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: old}, {Op: OpTypePut, Key: alias, Value: []byte("different key")},
		{Op: OpTypePut, Key: unknown, Value: []byte("foreign value")},
		{Op: OpTypePut, Key: marked, Value: []byte(RedisFenceValue)},
	}, nil, 1, 2, 12))
	require.NoError(t, opened.Close())

	capture, err := OpenRedisFenceCapture(path)
	require.NoError(t, err)
	require.EqualValues(t, 12, capture.AppliedIndex)
	require.EqualValues(t, 2, capture.Through)
	version, err := capture.Version(ctx, old)
	require.NoError(t, err)
	require.EqualValues(t, 2, version)
	for _, key := range [][]byte{unknown, marked, alias, []byte("some-user-key"), []byte("!redis|txn-wide-hash|missing")} {
		version, err := capture.Version(ctx, key)
		require.NoError(t, err)
		require.Zero(t, version)
	}
	require.NoError(t, capture.Close())
}

// legacyFenceInspectionContext lets the write land after the fence iterator
// has opened and before the protection iterators are created.
type legacyFenceInspectionContext struct {
	context.Context
	once       sync.Once
	beforeRead func()
}

func (c *legacyFenceInspectionContext) Err() error {
	c.once.Do(c.beforeRead)
	return c.Context.Err()
}

func TestInspectLegacyRedisFenceUsesOneReadView(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newLegacyFenceProofStore(t)

	userKey := []byte("collection")
	fence := append([]byte("!redis|txn-wide-set|"), userKey...)
	member := SetMemberKey(userKey, []byte("member"))
	require.NoError(t, s.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: fence},
		{Op: OpTypePut, Key: member, Value: []byte("member")},
	}, nil, 0, 10))

	inspectCtx := &legacyFenceInspectionContext{Context: ctx, beforeRead: func() {
		require.NoError(t, s.ApplyMutations(ctx, []*KVPairMutation{
			{Op: OpTypeDelete, Key: member},
			{Op: OpTypePut, Key: fence},
		}, nil, 10, 11))
	}}
	candidate := RedisFenceRetirement{Key: fence, CommitTS: 10}
	observation, err := s.InspectLegacyRedisFence(inspectCtx, candidate, 11, 11)
	require.NoError(t, err)
	require.Equal(t, LegacyRedisFenceObservation{Verdict: LegacyRedisFenceProtected, CommitTS: 10}, observation)

	observation, err = s.InspectLegacyRedisFence(ctx, candidate, 11, 11)
	require.NoError(t, err)
	require.Equal(t, LegacyRedisFenceObservation{Verdict: LegacyRedisFenceUpdated, CommitTS: 11}, observation)
}

func TestLegacyRedisFenceApplyProofIgnoresReplicaHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const captureTS = legacyRedisFenceMaxProtectionRows + 1
	const captureIndex = 20
	userKey := []byte("removed-set")
	fence := append([]byte("!redis|txn-wide-set|"), userKey...)
	member := SetMemberKey(userKey, []byte("member"))
	candidate := RedisFenceRetirement{Key: fence, CommitTS: captureTS}
	batch := LegacyRedisFenceBatch{
		PlanID: [32]byte{1}, Digest: [32]byte{2}, End: 2,
		CaptureAppliedIndex: captureIndex, CaptureThrough: captureTS, RetainedThrough: captureTS,
		Candidates: []RedisFenceRetirement{candidate, candidate},
	}

	leader := newLegacyFenceProofStore(t)
	follower := newLegacyFenceProofStore(t)
	for i := range legacyRedisFenceMaxProtectionRows {
		require.NoError(t, follower.PutAt(ctx, member, []byte("old value"), uint64(i+1), 0))
	}
	for _, s := range []*pebbleStore{leader, follower} {
		require.NoError(t, s.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
			{Op: OpTypeDelete, Key: member},
			{Op: OpTypePut, Key: fence},
		}, nil, captureTS-1, captureTS, captureIndex))
	}

	obs, err := follower.InspectLegacyRedisFence(ctx, batch.Candidates[0], captureTS, captureTS)
	require.NoError(t, err)
	require.Equal(t, LegacyRedisFenceUnknown, obs.Verdict)
	followerMask, err := follower.LegacyRedisFenceEligibilityAt(ctx, captureIndex, batch)
	require.NoError(t, err)
	require.Zero(t, followerMask)

	mask, err := leader.LegacyRedisFenceEligibilityAt(ctx, captureIndex, batch)
	require.NoError(t, err)
	require.EqualValues(t, 3, mask)
	batch.ProtectionIndex, batch.EligibleMask = captureIndex, mask

	for _, s := range []*pebbleStore{leader, follower} {
		var receipt LegacyRedisFenceReceipt
		require.NoError(t, s.ApplyRaftEntry(ctx, captureIndex+1, func(tx context.Context) error {
			receipt, err = s.StageLegacyRedisFenceGC(tx, batch)
			return err
		}))
		require.Equal(t, LegacyRedisFenceReceipt{Next: 2, Digest: batch.Digest, Retired: 1, Skipped: 1}, receipt)
	}
}

func TestLegacyRedisFenceGCHistoryHold(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := newLegacyFenceProofStore(t)
	fence := RedisFenceRetirement{Key: []byte("!redis|txn-wide-set|held"), CommitTS: 2}
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: fence.Key},
	}, nil, 1, fence.CommitTS, 10))
	hold := prepareTestHistoryHold(t, st)
	batch := LegacyRedisFenceBatch{
		PlanID: [32]byte{1}, Digest: [32]byte{2}, End: 1,
		CaptureAppliedIndex: 10, CaptureThrough: 2, RetainedThrough: 2,
		ProtectionIndex: 12, EligibleMask: 1, Candidates: []RedisFenceRetirement{fence},
	}
	apply := func(index uint64) error {
		return st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			_, err := st.StageLegacyRedisFenceGC(tx, batch)
			return err
		})
	}
	require.ErrorIs(t, apply(13), ErrMVCCHistoryHeld)
	receipt, err := st.LegacyRedisFenceReceipt(ctx, batch.PlanID)
	require.NoError(t, err)
	require.Empty(t, receipt)
	progress, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Empty(t, progress)
	obs, err := st.InspectLegacyRedisFence(ctx, fence, 2, 2)
	require.NoError(t, err)
	require.Equal(t, LegacyRedisFenceEligible, obs.Verdict)

	_, err = st.ApplyMVCCHistoryHold(ctx, 14, hold, MVCCHistoryRelease)
	require.NoError(t, err)
	batch.ProtectionIndex = 14
	require.NoError(t, apply(15))
	receipt, err = st.LegacyRedisFenceReceipt(ctx, batch.PlanID)
	require.NoError(t, err)
	require.Equal(t, LegacyRedisFenceReceipt{Next: 1, Digest: batch.Digest, Retired: 1}, receipt)
}

func newLegacyFenceProofStore(t *testing.T) *pebbleStore {
	t.Helper()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, opened.Close()) })
	s, ok := opened.(*pebbleStore)
	require.True(t, ok)
	return s
}
