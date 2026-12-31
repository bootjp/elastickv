package kv

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func ownerRecoveryFrames(t *testing.T, n raftengine.NativeConfiguration) [][]byte {
	t.Helper()
	reqs := ownerPrepareRequests()
	reqs[1], reqs[2] = reqs[2], reqs[1]
	m := TxnMeta{PrimaryKey: []byte("z"), CommitTS: 30, LockTTLms: defaultTxnLockTTLms}
	reqs[1].Mutations[0].Value = EncodeTxnMeta(m)
	for _, r := range reqs {
		r.ObservedRouteVersion = 0
	}
	owner, err := bindTxnOwner(reqs, 1)
	require.NoError(t, err)
	prepare, err := marshalTxnOwnerFrame(reqs[1])
	require.NoError(t, err)
	plan := multiShardTxn{primaryKey: m.PrimaryKey, owner: owner}
	commit, err := marshalTxnOwnerFrame(&pb.Request{IsTxn: true, Ts: 10, Phase: pb.Phase_COMMIT,
		Mutations: []*pb.Mutation{plan.terminalMeta(30), {Key: m.PrimaryKey, Op: pb.Op_PUT}}})
	require.NoError(t, err)
	return [][]byte{attemptMarker(1, n), ownerFormat.marker(1, n), prepare, commit}
}

func TestTxnOwnerSnapshotsAcrossCut(t *testing.T) {
	t.Parallel()
	frames := ownerRecoveryFrames(t, raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}})
	for cut := 0; cut <= len(frames); cut++ {
		original := dynamoReceiptFixture(t)
		for i, data := range frames[:cut] {
			original.SetApplyIndex(uint64(i + 1))
			require.Nil(t, original.Apply(data), "cut %d frame %d", cut, i)
		}
		snapshot, err := original.Snapshot()
		require.NoError(t, err)
		var buf bytes.Buffer
		_, err = snapshot.WriteTo(&buf)
		require.NoError(t, err)
		require.NoError(t, snapshot.Close())
		restored := dynamoReceiptFixture(t)
		require.NoError(t, restored.Restore(&buf))
		for i, data := range frames[cut:] {
			restored.SetApplyIndex(uint64(cut + i + 1))
			require.Nil(t, restored.Apply(data), "cut %d replay %d", cut, i)
		}
		require.NoError(t, restored.ValidateTxnOwnerRecovery(1, true))
		require.ErrorIs(t, restored.ValidateTxnOwnerRecovery(1, false), ErrTxnOwnerInactive)
		require.ErrorIs(t, restored.ValidateTxnOwnerRecovery(2, true), ErrTxnOwnerInactive)
		value, err := restored.store.GetAt(t.Context(), []byte("z"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("original"), value)
	}
}

func TestTxnOwnerConfigurationChanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := dynamoReceiptFixture(t)
	n := raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}
	frames := ownerRecoveryFrames(t, n)
	enabled := raftengine.RequiredFeatures{TxnOwners: true}
	native := func() *raftengine.NativeConfiguration { return &n }
	validate := func(data []byte) error { return f.ValidateAttemptProposal(ctx, 1, data, enabled, native) }
	legacy, err := marshalRaftCommand([]*pb.Request{ownerPrepareRequests()[1]})
	require.NoError(t, err)
	require.ErrorIs(t, validate(legacy), ErrTxnOwnerInactive)
	require.NoError(t, f.ValidateAttemptProposal(ctx, 1, legacy, raftengine.RequiredFeatures{}, native))
	require.ErrorIs(t, validate(frames[2]), ErrTxnOwnerInactive)
	for i, data := range frames[:2] {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply(data))
	}
	require.NoError(t, validate(frames[2]))
	require.ErrorIs(t, validate(frames[1]), ErrTxnOwnerInactive, "replayed marker has no fresh probe proof")
	require.ErrorIs(t, f.ValidateAttemptProposal(ctx, 1, frames[2], raftengine.RequiredFeatures{}, native), ErrTxnOwnerInactive)
	primary, err := DecodeTxnOwnerRaftPayload(frames[2])
	require.NoError(t, err)
	body, err := proto.Marshal(primary)
	require.NoError(t, err)
	require.ErrorIs(t, validate(append([]byte{raftEncodeSingle}, body...)), ErrTxnOwnerInactive)
	primary.Mutations[1].Value = []byte("different")
	forged, err := marshalTxnOwnerFrame(primary)
	require.NoError(t, err)
	require.ErrorIs(t, validate(forged), ErrTxnInvalidMeta)
	n.Index++
	require.ErrorIs(t, validate(frames[2]), ErrTxnOwnerInactive)
	require.NoError(t, validate(frames[3]))
	require.NoError(t, f.ValidateAttemptProposal(ctx, 1, frames[3], enabled, func() *raftengine.NativeConfiguration { return nil }))
	f.SetApplyIndex(3)
	require.IsType(t, (*haltApplyResponse)(nil), f.Apply(legacy))
}

func TestTxnOwnerRetirementFencesReplays(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTxnDecisionSweepStore(t, t.TempDir())
	f := newKVFSMWithHLC(st, nil, WithRouteHistory(nil, 1))
	frames := ownerRecoveryFrames(t, raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}})
	for i, data := range frames[:2] {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply(data))
	}
	require.NoError(t, st.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
		return st.StageTxnDecisionGCState(tx, store.TxnDecisionGCState{
			Groups: []uint64{1, 2}, Floor: 40, DrainedIndex: 2, RetiredIndex: 3,
		})
	}))
	for i, data := range frames[2:] {
		f.SetApplyIndex(uint64(i + 4))
		verdict, ok := f.Apply(data).(error)
		require.True(t, ok)
		require.ErrorIs(t, verdict, store.ErrTxnDecisionRetired)
		require.ErrorIs(t, verdict, ErrTransactionOutcomeUnknown)
	}
	exists, err := st.ExistsAt(ctx, txnLockKey([]byte("z")), ^uint64(0))
	require.NoError(t, err)
	require.False(t, exists)
}

func TestTxnOwnerWALRestart(t *testing.T) {
	dir := t.TempDir()
	requireOwnerTestDir(t, dir)
	g, stop := openItemReceiptEngine(t, dir, dynamoReceiptFixture(t))
	ctx := t.Context()
	require.NoError(t, g.activateAttempts(ctx, func(context.Context, string) error { return nil }))
	require.NoError(t, g.activateGroupFormats(ctx, func(context.Context, string, uint64, uint64) error { return nil }))
	n, _, ok := g.attemptCut()
	require.True(t, ok)
	for _, frame := range ownerRecoveryFrames(t, n)[2:] {
		result, err := g.Engine.Propose(ctx, frame)
		require.NoError(t, err)
		require.Nil(t, result.Response)
	}
	stop()
	restored := dynamoReceiptFixture(t)
	g, stop = openItemReceiptEngine(t, dir, restored)
	require.True(t, g.RequiresTxnOwners())
	value, err := restored.store.GetAt(ctx, []byte("z"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("original"), value)
	stop()
	for _, marker := range []string{raftbootstrap.MarkerLegacyFenced, "etcd+m1b+ddi1\n"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(marker), 0o600))
		reopened, openErr := newSingleRaftFactory().Create(itemReceiptConfig(dir, dynamoReceiptFixture(t)))
		if openErr == nil {
			require.NoError(t, reopened.Engine.Close())
			if reopened.Close != nil {
				require.NoError(t, reopened.Close())
			}
		}
		require.ErrorIs(t, openErr, ErrTxnOwnerInactive)
	}
}
