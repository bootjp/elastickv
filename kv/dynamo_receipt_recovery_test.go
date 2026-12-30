package kv

import (
	"bytes"
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func dynamoReceiptFixture(t *testing.T) *kvFSM {
	t.Helper()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	return newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
}

func receiptCutFrames(t *testing.T, key []byte) [][]byte {
	t.Helper()
	n := raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}
	v4, err := marshalRaftCommand([]*pb.Request{onePhaseReq(10, 20, 0, key, []byte("before"))})
	require.NoError(t, err)
	v5, err := marshalDynamoItemFrame(itemReceiptRequest(key, 21, 30, 0, "after"))
	require.NoError(t, err)
	return [][]byte{attemptMarker(1, n), v4, dynamoActivationMarker(1, n), v5}
}

func TestDynamoReceiptSnapshotsAcrossCut(t *testing.T) {
	t.Parallel()
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	frames := receiptCutFrames(t, key)
	for cut := 0; cut <= len(frames); cut++ {
		original := dynamoReceiptFixture(t)
		for i, data := range frames[:cut] {
			original.SetApplyIndex(uint64(i + 1))
			require.Nil(t, original.Apply(data))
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
			require.Nil(t, restored.Apply(data), "cut at %d, replay offset %d", cut, i)
		}
		require.NoError(t, requireDynamoActivation(t.Context(), restored.store, 1, nil))
		verifyReceiptCut(t, restored, key)
	}
}

func verifyReceiptCut(t *testing.T, f *kvFSM, key []byte) {
	t.Helper()
	ctx := t.Context()
	// Both replies were lost. Replaying either original request must be
	// a no-op even though a newer value superseded the pre-cut write.
	f.SetApplyIndex(5)
	require.NoError(t, applyFSMRequest(t, f, onePhaseReq(10, 40, 20, key, []byte("before"))))
	require.NoError(t, applyItemAttempt(t, f, itemReceiptRequest(key, 21, 50, 30, "after")))
	latest, ok, err := f.store.LatestCommitTS(ctx, key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(30), latest)
	value, err := f.store.GetAt(ctx, key, math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, []byte("after"), value)
	v4, ok, err := f.store.LatestCommitTS(ctx, txnAttemptReceiptKey(key))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(20), v4)
	v5, ok, err := f.store.LatestCommitTS(ctx, TxnMeta{PrimaryKey: key, DynamoItemReceipt: true}.attemptReceiptKey())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(30), v5)
}

func openItemReceiptEngine(t *testing.T, dir string, f *kvFSM) (*ShardGroup, func()) {
	t.Helper()
	rt, err := newSingleRaftFactory().Create(itemReceiptConfig(dir, f))
	require.NoError(t, err)
	g := &ShardGroup{Engine: rt.Engine, Store: f.store}
	closeNode := func() {
		require.NoError(t, rt.Engine.Close())
		if rt.Close != nil {
			require.NoError(t, rt.Close())
		}
	}
	waitRedisFenceGCLeader(t, []*redisFenceGCTestNode{{group: g}}, "")
	return g, closeNode
}

func itemReceiptConfig(dir string, f *kvFSM) raftengine.FactoryConfig {
	return raftengine.FactoryConfig{
		GroupID: 1, LocalID: "ddb-single", LocalAddress: "127.0.0.1:1", Bootstrap: true, StateMachine: f, DataDir: dir,
	}
}

func seedReceiptWAL(t *testing.T, dir string, key []byte) {
	t.Helper()
	ctx := t.Context()
	g, stop := openItemReceiptEngine(t, dir, dynamoReceiptFixture(t))
	defer stop()
	require.NoError(t, g.activateAttempts(ctx, func(context.Context, string) error { return nil }))
	frames := receiptCutFrames(t, key)
	before, err := g.Engine.Propose(ctx, frames[1])
	require.NoError(t, err)
	require.Nil(t, before.Response)
	require.NoError(t, g.activateDynamoReceipts(ctx, func(context.Context, string, uint64, uint64) error { return nil }))
	after, err := g.Engine.Propose(ctx, frames[3])
	require.NoError(t, err)
	require.Nil(t, after.Response)
}

func TestDynamoReceiptWALRestart(t *testing.T) {
	dir := t.TempDir()
	requireDynamoTestDir(t, dir)
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	seedReceiptWAL(t, dir, key)
	f := dynamoReceiptFixture(t)
	g, stop := openItemReceiptEngine(t, dir, f)
	require.True(t, g.RequiresDynamoItemReceipts())
	stop()
	verifyReceiptCut(t, f, key)
	// Simulate a restored pre-cut directory marker paired with newer WAL.
	// The recovered control record must block participation on the old wire.
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	reopened, err := newSingleRaftFactory().Create(itemReceiptConfig(dir, dynamoReceiptFixture(t)))
	if err == nil {
		require.NoError(t, reopened.Engine.Close())
		if reopened.Close != nil {
			require.NoError(t, reopened.Close())
		}
	}
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
}

func TestDynamoReceiptBeforeActivation(t *testing.T) {
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	frames := receiptCutFrames(t, key)
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	for i, frame := range frames[:2] {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply(frame))
	}
	f.SetApplyIndex(3)
	require.IsType(t, (*haltApplyResponse)(nil), f.Apply(frames[3]))
	index, present := g17AppliedIndex(t, f.store)
	require.True(t, present)
	require.Equal(t, uint64(2), index)
	ts, found, err := f.store.LatestCommitTS(t.Context(), key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(20), ts)
	_, found, err = f.store.LatestCommitTS(t.Context(), TxnMeta{PrimaryKey: key, DynamoItemReceipt: true}.attemptReceiptKey())
	require.NoError(t, err)
	require.False(t, found)
}

func TestDynamoReceiptRejectDifferentConfigurationAtApply(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	frames := receiptCutFrames(t, []byte(DynamoItemPrefix+"table|1|a\x00\x01"))
	for i, frame := range frames[:2] {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply(frame))
	}
	f.SetApplyIndex(3)
	marker := dynamoActivationMarker(1, raftengine.NativeConfiguration{Index: 2, Voters: []uint64{1}})
	require.IsType(t, (*haltApplyResponse)(nil), f.Apply(marker))
	idx, present := g17AppliedIndex(t, st)
	require.True(t, present)
	require.Equal(t, uint64(2), idx)
	got, err := readDynamoActivation(t.Context(), st, 1)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestDynamoReceiptPreservesUnrelatedOnlineMigration(t *testing.T) {
	for _, sealed := range []bool{false, true} {
		f, st := onlineRegressionFSM(t, sealed)
		ctx := t.Context()
		key := []byte(DynamoItemPrefix + "aaa|1|item\x00\x01")
		n := raftengine.NativeConfiguration{Index: 9, Voters: []uint64{1}}
		f.SetApplyIndex(12)
		require.Nil(t, f.Apply(attemptMarker(1, n)))
		f.SetApplyIndex(13)
		require.Nil(t, f.Apply(dynamoActivationMarker(1, n)))
		require.NoError(t, applyItemAttempt(t, f, itemReceiptRequest(key, 20, 30, 0, "value")))
		val, err := st.GetAt(ctx, key, 30)
		require.NoError(t, err)
		require.Equal(t, "value", string(val))
		session, err := store.ReadOnlineMigrationSession(ctx, st, 9)
		require.NoError(t, err)
		require.Empty(t, session.Invalid)
		require.Equal(t, sealed, session.Sealed)
	}
}

func TestDynamoReceiptInvalidatesOverlappingOnlineMigration(t *testing.T) {
	ctx := t.Context()
	key := []byte(DynamoItemPrefix + "aaa|1|item\x00\x01")
	session := onlineRegressionSession()
	session.RouteStart = dynamoRouteKey(key)
	session.RouteEnd = store.PrefixScanEnd(session.RouteStart)
	st := g17OpenStore(t, t.TempDir())
	f := g17FSM(t, st, WithRouteHistory(nil, 1))
	require.NoError(t, f.RecordAppliedConfiguration(9))
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	readiness, ok := st.(store.MigrationTargetReadinessRaftWriter)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		if err := store.StartOnlineMigrationSession(tx, st, session); err != nil {
			return err
		}
		return readiness.ApplyTargetStagedReadinessAt(tx, store.TargetStagedReadinessState{
			JobID: 9, MigrationJobID: 9, Armed: true, TrackWrites: true, RetentionPinTS: 1,
			MinWriteTSExclusive: 1, RouteStart: session.RouteStart, RouteEnd: session.RouteEnd,
		}, 10)
	}))
	n := raftengine.NativeConfiguration{Index: 9, Voters: []uint64{1}}
	f.SetApplyIndex(12)
	require.Nil(t, f.Apply(attemptMarker(1, n)))
	f.SetApplyIndex(13)
	require.Nil(t, f.Apply(dynamoActivationMarker(1, n)))

	require.ErrorIs(t, applyItemAttempt(t, f, itemReceiptRequest(key, 20, 30, 0, "value")), ErrRouteCutoverPending)
	_, err := st.GetAt(ctx, key, 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	session, err = store.ReadOnlineMigrationSession(ctx, st, 9)
	require.NoError(t, err)
	require.Equal(t, "unsupported data entry", session.Invalid)
	require.False(t, session.Sealed)

	idx, present := g17AppliedIndex(t, st)
	require.True(t, present)
	require.ErrorIs(t, applier.ApplyRaftEntry(ctx, idx+1, func(tx context.Context) error {
		_, err := store.SealOnlineMigrationSession(tx, st, 9, 9)
		return err
	}), store.ErrOnlineMigrationInvalid)
}
