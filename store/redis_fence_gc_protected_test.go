package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtectedRedisFenceDeletionRequiresExactCertificate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	key := []byte("!redis|txn-wide-list|protect")
	version := RedisFenceRetirement{Key: key, CommitTS: 20}
	certificate := [32]byte{1}
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 10, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), version.CommitTS, 0))
	require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		receipt, err := st.StageProtectedRedisFenceGC(tx, ProtectedRedisFenceGCBatch{
			Operation: certificate, Scope: [32]byte{9}, WriteFloor: 5,
			Candidates: []RedisFenceRetirement{version},
		})
		require.Len(t, receipt.Retired, 1)
		return err
	}))
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 30, 0))

	auth := func(context.Context) (func(), error) { return func() {}, nil }
	cut := [32]byte{9}
	st.SetMinRetainedTS(version.CommitTS)
	require.NoError(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, cut, auth))
	present, err := st.CommittedVersionAt(ctx, key, version.CommitTS)
	require.NoError(t, err)
	require.True(t, present, "a point at the retained boundary must survive")

	st.SetMinRetainedTS(version.CommitTS + 1)
	require.NoError(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, [32]byte{2}, auth))
	require.ErrorIs(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, cut, func(context.Context) (func(), error) {
		return nil, ErrMigrationOwnership
	}), ErrMigrationOwnership, "authority failure must stop reclamation")
	present, err = st.CommittedVersionAt(ctx, key, version.CommitTS)
	require.NoError(t, err)
	require.True(t, present, "a mismatched cut or rejected authority cannot delete")

	require.NoError(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, cut, auth))
	require.NoError(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, cut, auth), "physical retry")

	for timestamp, expected := range map[uint64]bool{10: true, 20: false, 30: true} {
		present, err := st.CommittedVersionAt(ctx, key, timestamp)
		require.NoError(t, err)
		require.Equal(t, expected, present, "version %d", timestamp)
	}
}

func TestProtectedRedisFenceRetirementAtomicallyRemembersDelayedRetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	key := []byte("!redis|txn-wide-list|retry")
	version := RedisFenceRetirement{Key: key, CommitTS: 20}
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), version.CommitTS, 0))
	first := ProtectedRedisFenceGCBatch{
		Operation: [32]byte{1}, Scope: [32]byte{9}, WriteFloor: 10,
		Candidates: []RedisFenceRetirement{version}, NextCursor: []byte("after first"),
	}
	apply := func(index uint64, cmd ProtectedRedisFenceGCBatch, abort error) (ProtectedRedisFenceGCReceipt, error) {
		t.Helper()
		var receipt ProtectedRedisFenceGCReceipt
		err := st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			var err error
			receipt, err = st.StageProtectedRedisFenceGC(tx, cmd)
			if err != nil {
				return err
			}
			return abort
		})
		return receipt, err
	}

	_, err := apply(1, first, ErrMigrationOwnership)
	require.ErrorIs(t, err, ErrMigrationOwnership)
	progress, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Zero(t, progress.ReadFloor, "aborted entry cannot advance the OCC floor")
	_, err = st.ProtectedRedisFenceGCReceipt(ctx, first.Scope, first.ExpectedSequence)
	require.ErrorIs(t, err, ErrKeyNotFound)
	marked, err := st.GetAt(ctx, key, version.CommitTS)
	require.NoError(t, err)
	require.Equal(t, []byte(RedisFenceValue), marked)

	applied, err := apply(1, first, nil)
	require.NoError(t, err)
	require.Equal(t, [][32]byte{protectedRedisFenceVersionDigest(version)}, applied.Retired)
	require.EqualValues(t, version.CommitTS, applied.Progress.ReadFloor)
	second := ProtectedRedisFenceGCBatch{
		Operation: [32]byte{2}, Scope: first.Scope, WriteFloor: 10, ExpectedSequence: 1,
		NextCursor: []byte("after second"),
	}
	latest, err := apply(2, second, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, latest.Progress.Sequence)

	retry, err := apply(3, first, nil)
	require.NoError(t, err)
	require.Equal(t, applied, retry)
	first.NextCursor = nil
	_, err = apply(4, first, nil)
	require.ErrorIs(t, err, ErrInvalidRedisFenceGCBatch)
	progress, err = st.ProtectedRedisFenceGCProgress(ctx, first.Scope)
	require.NoError(t, err)
	require.Equal(t, latest.Progress, progress)
}

func TestProtectedRedisFenceLocalDeletionCannotExposeAnOlderRetirementCandidate(t *testing.T) {
	for _, locallyCollected := range []bool{false, true} {
		name := "retained"
		if locallyCollected {
			name = "collected"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			key := []byte("!redis|txn-wide-list|head")
			cut := [32]byte{9}
			require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 10, 0))
			require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 20, 0))
			require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
				receipt, err := st.StageProtectedRedisFenceGC(tx, ProtectedRedisFenceGCBatch{
					Operation: [32]byte{1}, Scope: cut, WriteFloor: 5,
					Candidates: []RedisFenceRetirement{{Key: key, CommitTS: 20}},
				})
				require.Len(t, receipt.Retired, 1)
				return err
			}))
			if locallyCollected {
				st.SetMinRetainedTS(21)
				require.NoError(t, st.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{{Key: key, CommitTS: 20}},
					cut, func(context.Context) (func(), error) { return func() {}, nil }))
			}
			present, err := st.CommittedVersionAt(ctx, key, 20)
			require.NoError(t, err)
			require.Equal(t, !locallyCollected, present)
			if locallyCollected {
				conflict, known, err := st.LatestCommitTS(ctx, key)
				require.NoError(t, err)
				require.True(t, known)
				require.EqualValues(t, 20, conflict, "stale writers still observe the certified conflict timestamp")
			}
			require.NoError(t, st.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
				receipt, err := st.StageProtectedRedisFenceGC(tx, ProtectedRedisFenceGCBatch{
					Operation: [32]byte{2}, Scope: cut, WriteFloor: 5, ExpectedSequence: 1,
					Candidates: []RedisFenceRetirement{{Key: key, CommitTS: 10}},
				})
				require.Empty(t, receipt.Retired, "cached Raft head must mask the older marker")
				require.EqualValues(t, 1, receipt.Progress.Retired)
				return err
			}))
		})
	}
}

func TestProtectedRedisFenceCertificateSurvivesRetryWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	key := []byte("!redis|txn-wide-list|receipt-window")
	version := RedisFenceRetirement{Key: key, CommitTS: 20}
	cut := [32]byte{9}
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), version.CommitTS, 0))
	for seq := uint64(0); seq <= protectedRedisFenceReceiptWindow; seq++ {
		cmd := ProtectedRedisFenceGCBatch{Operation: [32]byte{byte(seq + 1)}, Scope: cut, WriteFloor: 5, ExpectedSequence: seq}
		if seq == 0 {
			cmd.Candidates = []RedisFenceRetirement{version}
		}
		require.NoError(t, st.ApplyRaftEntry(ctx, seq+1, func(tx context.Context) error {
			_, err := st.StageProtectedRedisFenceGC(tx, cmd)
			return err
		}))
	}
	_, err := st.ProtectedRedisFenceGCReceipt(ctx, cut, 0)
	require.ErrorIs(t, err, ErrKeyNotFound)
	latest, err := st.ProtectedRedisFenceGCReceipt(ctx, cut, protectedRedisFenceReceiptWindow)
	require.NoError(t, err)
	require.EqualValues(t, 20, latest.Progress.ReadFloor)

	image, err := st.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = image.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	recovered := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, recovered.RestoreRaftSnapshotGeneration(bytes.NewReader(payload.Bytes()),
		protectedRedisFenceReceiptWindow+1, []byte("protected-fence-cut"), func() error { return nil }))
	restored, err := recovered.CommittedVersionAt(ctx, key, version.CommitTS)
	require.NoError(t, err)
	require.True(t, restored, "restored snapshot carries the outstanding certificate")
	recovered.SetMinRetainedTS(21)
	require.NoError(t, recovered.ReclaimProtectedRedisFenceGC(ctx, []RedisFenceRetirement{version}, cut,
		func(context.Context) (func(), error) { return func() {}, nil }))
	present, err := recovered.CommittedVersionAt(ctx, key, version.CommitTS)
	require.NoError(t, err)
	require.False(t, present)
}
