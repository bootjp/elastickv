package kv

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestStagedTerminalResolutionWaitsForPromotion(t *testing.T) {
	t.Parallel()
	for _, phase := range []pb.Phase{pb.Phase_COMMIT, pb.Phase_ABORT} {
		t.Run(phase.String(), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			st := store.NewMVCCStore()
			fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(forbiddenApplyWatcher{}, 1)).(*kvFSM)
			require.True(t, ok)
			owner := installStagedOwnershipEvidence(t, fsm, 7, applyRouteContextDescriptor())
			key := []byte("n")
			const startTS, endTS = 110, 120
			stagedLock := distribution.MigrationStagedDataKey(owner.JobID, txnLockKey(key))
			stagedIntent := distribution.MigrationStagedDataKey(owner.JobID, txnIntentKey(key))
			require.NoError(t, st.PutAt(ctx, stagedLock, encodeTxnLock(txnLock{
				StartTS: startTS, PrimaryKey: key, IsPrimaryKey: true,
			}), startTS, 0))
			require.NoError(t, st.PutAt(ctx, stagedIntent, encodeTxnIntent(txnIntent{
				StartTS: startTS, Op: txnIntentOpPut, Value: []byte("value"),
			}), startTS, 0))
			fsm.SetApplyIndex(4)
			require.Nil(t, fsm.Apply(EncodePrefixCommitTSFenceActivation()))
			promote, err := MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: owner.JobID, MaxVersions: 1})
			require.NoError(t, err)
			fsm.SetApplyIndex(5)
			result, ok := fsm.Apply(promote).(store.PromoteVersionsResult)
			require.True(t, ok)
			require.False(t, result.Done)
			_, err = st.GetAt(ctx, txnIntentKey(key), ^uint64(0))
			require.NoError(t, err)
			_, err = st.GetAt(ctx, stagedLock, ^uint64(0))
			require.NoError(t, err)

			terminal := &pb.Request{IsTxn: true, Phase: phase, Ts: startTS,
				ReadKeys: [][]byte{distribution.MigrationStagedDataKey(owner.JobID, key)}, Mutations: []*pb.Mutation{
					txnMetaMutation(key, endTS), {Op: pb.Op_PUT, Key: key},
				}}
			require.ErrorIs(t, CheckMigrationRequest(ctx, st, 1, terminal), ErrRouteCutoverPending)
			fsm.SetApplyIndex(6)
			require.ErrorIs(t, applyFSMRequest(t, fsm, terminal), ErrRouteCutoverPending)
			for _, decision := range [][]byte{txnCommitKey(key, startTS), txnRollbackKey(key, startTS)} {
				_, err := st.GetAt(ctx, decision, ^uint64(0))
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}

			promote, err = MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: owner.JobID})
			require.NoError(t, err)
			fsm.SetApplyIndex(7)
			result, ok = fsm.Apply(promote).(store.PromoteVersionsResult)
			require.True(t, ok)
			require.True(t, result.Done)
			terminal.ReadKeys = nil // The normal terminal request carries the logical mutation keys.
			require.NoError(t, CheckMigrationRequest(ctx, st, 1, terminal))
			fsm.SetApplyIndex(8)
			require.NoError(t, applyFSMRequest(t, fsm, terminal))
			fsm.SetApplyIndex(9)
			require.NoError(t, applyFSMRequest(t, fsm, terminal))
			for _, artifact := range [][]byte{txnLockKey(key), txnIntentKey(key), stagedLock, stagedIntent} {
				_, err := st.GetAt(ctx, artifact, ^uint64(0))
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
			value, err := st.GetAt(ctx, key, endTS)
			if phase == pb.Phase_COMMIT {
				require.NoError(t, err)
				require.Equal(t, []byte("value"), value)
			} else {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
			// Exact promotion can leave older staged rows behind. A terminal
			// replay must rely only on the ordinary decision and artifacts.
			require.NoError(t, st.PutAt(ctx, stagedLock, encodeTxnLock(txnLock{
				StartTS: startTS, PrimaryKey: key, IsPrimaryKey: true,
			}), startTS, 0))
			require.NoError(t, st.PutAt(ctx, stagedIntent, encodeTxnIntent(txnIntent{
				StartTS: startTS, Op: txnIntentOpPut, Value: []byte("old-history"),
			}), startTS, 0))
			terminal.ReadKeys = [][]byte{distribution.MigrationStagedDataKey(owner.JobID, key)}
			fsm.SetApplyIndex(10)
			require.NoError(t, applyFSMRequest(t, fsm, terminal))
			_, err = st.GetAt(ctx, stagedLock, ^uint64(0))
			require.NoError(t, err, "a terminal retry must not act on leftover staged history")

			writer, ok := st.(store.MigrationOwnershipStore)
			require.True(t, ok)
			owner.Staged = false
			owner.CatalogVersion++
			owner.DescriptorHash = make([]byte, 32)
			owner.DescriptorHash[0] = 1
			require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, owner, 11))
			progress, ok := st.(store.MigrationPromotionStateReader)
			require.True(t, ok)
			_, found, err := progress.MigrationPromotionState(ctx, owner.JobID)
			require.NoError(t, err)
			require.False(t, found)
			require.NoError(t, CheckMigrationRequest(ctx, st, 1, terminal))
			fsm.SetApplyIndex(12)
			require.NoError(t, applyFSMRequest(t, fsm, terminal))

		})
	}
}

func TestStagedTerminalResolutionRequiresTargetOwnership(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	deterministicMigrationGuard(t, st, false)
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(forbiddenApplyWatcher{}, 1)).(*kvFSM)
	require.True(t, ok)
	fsm.SetApplyIndex(9)
	require.Nil(t, fsm.Apply(EncodePrefixCommitTSFenceActivation()))

	key := []byte("n")
	request := &pb.Request{IsTxn: true, Phase: pb.Phase_COMMIT, Ts: 110, Mutations: []*pb.Mutation{
		txnMetaMutation([]byte("primary-on-another-group"), 120), {Op: pb.Op_PUT, Key: key},
	}}
	require.ErrorIs(t, CheckMigrationRequest(t.Context(), st, 1, request), ErrRouteCutoverPending)
	fsm.SetApplyIndex(10)
	require.ErrorIs(t, applyFSMRequest(t, fsm, request), ErrRouteCutoverPending,
		"an empty ordinary namespace does not prove an unpromoted secondary resolved")

	// A participating primary can appear in the ordinary read keys when the
	// terminal request only mutates a secondary outside the guarded range.
	request.Mutations = []*pb.Mutation{txnMetaMutation(key, 120), {Op: pb.Op_PUT, Key: []byte("zz")}}
	request.ReadKeys = [][]byte{key}
	require.ErrorIs(t, CheckMigrationRequest(t.Context(), st, 1, request), ErrRouteCutoverPending)
	fsm.SetApplyIndex(11)
	require.ErrorIs(t, applyFSMRequest(t, fsm, request), ErrRouteCutoverPending)
}

func TestStagedTerminalResolutionIgnoresUnrelatedAliasForSourceDrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(forbiddenApplyWatcher{}, 1)).(*kvFSM)
	require.True(t, ok)
	targetRoute := applyRouteContextDescriptor()
	targetRoute.End = []byte("m")
	target := installStagedOwnershipEvidence(t, fsm, 7, targetRoute)

	key := []byte("n")
	const startTS, endTS = 110, 120
	require.NoError(t, st.PutAt(ctx, txnLockKey(key), encodeTxnLock(txnLock{
		StartTS: startTS, PrimaryKey: key, IsPrimaryKey: true,
	}), startTS, 0))
	require.NoError(t, st.PutAt(ctx, txnIntentKey(key), encodeTxnIntent(txnIntent{
		StartTS: startTS, Op: txnIntentOpPut, Value: []byte("source"),
	}), startTS, 0))
	retireServingSource(t, st)
	fsm.SetApplyIndex(10)
	require.Nil(t, fsm.Apply(EncodePrefixCommitTSFenceActivation()))

	terminal := &pb.Request{
		IsTxn: true, Phase: pb.Phase_COMMIT, Ts: startTS,
		ReadKeys:  [][]byte{distribution.MigrationStagedDataKey(target.JobID, []byte("b"))},
		Mutations: []*pb.Mutation{txnMetaMutation(key, endTS), {Op: pb.Op_PUT, Key: key}},
	}
	require.NoError(t, CheckMigrationRequest(ctx, st, 1, terminal))
	fsm.SetApplyIndex(11)
	require.NoError(t, applyFSMRequest(t, fsm, terminal))
	value, err := st.GetAt(ctx, key, endTS)
	require.NoError(t, err)
	require.Equal(t, []byte("source"), value)
}
