package kv

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// twoGroupReadFixture is two single-node Raft groups behind one
// ShardStore: keys in [a, b) live on group 1, keys from b on group 2.
type twoGroupReadFixture struct {
	shards *ShardStore
	groups map[uint64]*ShardGroup
	stores map[uint64]store.MVCCStore
}

type watermarkFollowerEngine struct {
	raftengine.Engine
	leader raftengine.LeaderInfo
}

func (watermarkFollowerEngine) State() raftengine.State            { return raftengine.StateFollower }
func (e watermarkFollowerEngine) Leader() raftengine.LeaderInfo    { return e.leader }
func (watermarkFollowerEngine) VerifyLeader(context.Context) error { return nil }

func newTwoGroupReadFixture(t *testing.T) *twoGroupReadFixture {
	t.Helper()
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte("a"), End: []byte("b"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("b"), End: nil, GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	f := &twoGroupReadFixture{groups: map[uint64]*ShardGroup{}, stores: map[uint64]store.MVCCStore{}}
	for _, gid := range []uint64{1, 2} {
		st, err := store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { _ = st.Close() })
		r, stop := newSingleRaft(t, "g"+string(rune('0'+gid)), NewKvFSMWithHLC(st, NewHLC()))
		t.Cleanup(stop)
		f.groups[gid] = &ShardGroup{Engine: r, Store: st, Txn: NewLeaderProxyWithEngine(r)}
		f.stores[gid] = st
	}
	f.shards = NewShardStore(engine, f.groups).WithReadWatermarkAdvance()
	return f
}

func (f *twoGroupReadFixture) onePhase(t *testing.T, gid, start, commit uint64, key, val string, readKeys ...string) error {
	t.Helper()
	var rk [][]byte
	for _, k := range readKeys {
		rk = append(rk, []byte(k))
	}
	req := onePhaseTxnRequestWithPrevCommit(start, commit, 0, []byte(key),
		[]*Elem[OP]{{Op: Put, Key: []byte(key), Value: []byte(val)}}, rk, 0, nil)
	_, err := f.groups[gid].Txn.Commit(context.Background(), []*pb.Request{req})
	return err
}

// A one-phase write whose commit timestamp was allocated before a newer
// commit on another group, and which applies on a lagging group after a
// reader took the cross-group snapshot, must not land below that snapshot
// (G0 across groups, serializable isolation audit "Multi-group
// deployments"). The read at s raises the lagging group's watermark to s,
// so the late write is fenced and the snapshot stays stable.
func TestShardStoreSnapshotReadAdvancesLaggingGroupWatermark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newTwoGroupReadFixture(t)

	require.NoError(t, f.onePhase(t, 2, 5, 10, "b-k", "old"))
	// W_A at c2 = 30 applies first on group 1; W_B, allocated c1 = 20
	// earlier, is still in flight for group 2.
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-k", "x"))

	s := f.shards.LastCommitTS()
	require.Equal(t, uint64(30), s)
	v1, err := f.shards.GetAt(ctx, []byte("b-k"), s)
	require.NoError(t, err)
	require.Equal(t, "old", string(v1))
	require.GreaterOrEqual(t, f.stores[2].LastCommitTS(), s,
		"the read at s must raise the lagging group's watermark to s")

	// W_B lands now: c1 = 20 is at or below the advanced watermark, so the
	// commit-ts fence rejects it and the writer retries above s.
	errWB := f.onePhase(t, 2, 10, 20, "b-k", "new")
	require.ErrorIs(t, errWB, store.ErrWriteConflict)

	v2, err := f.shards.GetAt(ctx, []byte("b-k"), s)
	require.NoError(t, err)
	require.Equal(t, "old", string(v2), "the snapshot at s changed after the read")

	// T commits f(read) with b-k in its read set; W_B's write was never
	// acknowledged, so nothing is lost.
	require.NoError(t, f.onePhase(t, 2, s, 40, "b-k", "old+1", "b-k"))
}

func TestLegacyMetadataDiagnosticPageAdvancesLaggingGroupWatermark(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	require.NoError(t, f.shards.engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 2,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	key := store.HashMetaKey([]byte("zebra"))
	require.NoError(t, f.stores[1].PutAt(t.Context(), key, []byte("legacy"), 5, 0))
	require.NoError(t, f.onePhase(t, 2, 10, 30, "m-watermark", "x"))
	require.Less(t, f.stores[1].LastCommitTS(), uint64(30))

	page, err := f.shards.ScanGroupOwnedPageAt(t.Context(), 1, []byte(store.HashMetaPrefix),
		store.PrefixScanEnd([]byte(store.HashMetaPrefix)), 10, 30)
	require.NoError(t, err)
	require.Len(t, page.LegacyRows, 1)
	require.GreaterOrEqual(t, f.stores[1].LastCommitTS(), uint64(30),
		"diagnostic scans must fence late writes before reading the page")
	require.ErrorIs(t, f.onePhase(t, 1, 10, 20, "a-late", "new"), store.ErrWriteConflict)
}

func TestLegacyMetadataDiagnosticPageSkipsRemoteOwnerWatermark(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	require.NoError(t, f.shards.engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 2,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	key := store.HashMetaKey([]byte("zebra"))
	require.NoError(t, f.stores[1].PutAt(t.Context(), key, []byte("legacy"), 5, 0))
	require.NoError(t, f.stores[2].PutAt(t.Context(), []byte("m-old"), []byte("old"), 5, 0))
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-watermark", "x"))
	f.groups[2].Engine = watermarkFollowerEngine{leader: raftengine.LeaderInfo{ID: "remote", Address: "127.0.0.1:1"}}

	page, err := f.shards.ScanGroupOwnedPageAt(t.Context(), 1, []byte(store.HashMetaPrefix),
		store.PrefixScanEnd([]byte(store.HashMetaPrefix)), 10, 30)
	require.NoError(t, err)
	require.Equal(t, []LegacyMetadataRow{{Row: &store.KVPair{Key: key, Value: []byte("legacy")},
		OwnerGroupID: 2, Reason: LegacyMetadataOwnerLedElsewhere}}, page.LegacyRows)
	require.Equal(t, uint64(5), f.stores[2].LastCommitTS(), "the audit must not advance a remote owner's watermark")
}

func TestAdvanceReadWatermarkForGroupReturnsLocalApplyReceipt(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)

	first, err := f.shards.AdvanceReadWatermarkForGroup(t.Context(), 2, 42)
	require.NoError(t, err)
	require.Equal(t, uint64(2), first.GroupID)
	require.Equal(t, uint64(42), first.RequestedTimestamp)
	require.GreaterOrEqual(t, first.AppliedTimestamp, uint64(42))
	require.NotZero(t, first.CommitIndex)
	require.Equal(t, f.stores[2].LastCommitTS(), first.AppliedTimestamp)

	second, err := f.shards.AdvanceReadWatermarkForGroup(t.Context(), 2, 42)
	require.NoError(t, err)
	require.Greater(t, second.CommitIndex, first.CommitIndex,
		"an explicit startup fence must commit even when the watermark already covers it")
	require.GreaterOrEqual(t, second.AppliedTimestamp, first.AppliedTimestamp)
}

func TestAdvanceReadWatermarkForGroupRejectsUnreceiptableRequests(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)

	for _, ts := range []uint64{0, ^uint64(0)} {
		_, err := f.shards.AdvanceReadWatermarkForGroup(t.Context(), 1, ts)
		require.ErrorIs(t, err, ErrInvalidWatermarkAdvance)
	}
	farFuture := uint64(time.Now().Add(24*time.Hour).UnixMilli()) << hlcLogicalBits
	_, err := f.shards.AdvanceReadWatermarkForGroup(t.Context(), 1, farFuture)
	require.ErrorIs(t, err, ErrInvalidWatermarkAdvance)
	_, err = f.shards.AdvanceReadWatermarkForGroup(t.Context(), 99, 42)
	require.ErrorIs(t, err, ErrWatermarkAdvanceReceiptUnavailable)
}

func TestAdvanceReadWatermarkForGroupDoesNotAcceptForwardedNoopAsReceipt(t *testing.T) {
	t.Parallel()
	service := &forwardingAdminServer{emptyReceipt: true}
	addr := grpctest.Serve(t, func(server *grpc.Server) { pb.RegisterInternalServer(server, service) })
	st := store.NewMVCCStore()
	require.NoError(t, st.ApplyMutationsRaftAt(t.Context(), nil, nil, 50, 50, 1))
	engine := watermarkFollowerEngine{leader: raftengine.LeaderInfo{ID: "leader", Address: addr}}
	group := &ShardGroup{Engine: engine, Store: st, proposer: &recordingAdminProposer{}}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{1: group})
	t.Cleanup(func() { require.NoError(t, shards.connCache.Close()) })

	_, err := shards.AdvanceReadWatermarkForGroup(t.Context(), 1, 50)
	require.ErrorIs(t, err, ErrWatermarkAdvanceReceiptUnavailable)
	service.mu.Lock()
	require.Equal(t, EncodeWatermarkAdvance(50), service.payload)
	require.True(t, service.forceEntry)
	service.mu.Unlock()
}

// The same advance covers a single-route range read.
func TestShardStoreSnapshotScanAdvancesLaggingGroupWatermark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newTwoGroupReadFixture(t)

	require.NoError(t, f.onePhase(t, 2, 5, 10, "b-k", "old"))
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-k", "x"))

	s := f.shards.LastCommitTS()
	kvs, err := f.shards.ScanAt(ctx, []byte("b"), nil, 10, s)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.GreaterOrEqual(t, f.stores[2].LastCommitTS(), s)
	require.ErrorIs(t, f.onePhase(t, 2, 10, 20, "b-k", "new"), store.ErrWriteConflict)
}

// A scan from "a" visits group 1's route first and group 2's second; the
// second route's group must advance too. A fresh fixture, because a prior
// "b" scan would already have advanced group 2.
func TestShardStoreSnapshotMultiRouteScanAdvancesLaggingGroupWatermark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newTwoGroupReadFixture(t)

	require.NoError(t, f.onePhase(t, 2, 5, 10, "b-k", "old"))
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-k", "x"))

	s := f.shards.LastCommitTS()
	kvs, err := f.shards.ScanAt(ctx, []byte("a"), nil, 10, s)
	require.NoError(t, err)
	require.Len(t, kvs, 2)
	require.GreaterOrEqual(t, f.stores[2].LastCommitTS(), s,
		"the second route's group watermark must advance to s")
}

// A read timestamp above every watermark this node has applied did not
// come from a cluster snapshot (a client-chosen Ts, or the empty-store
// sentinel), so it is served as before and advances nothing.
func TestShardStoreReadAboveLocalWatermarksDoesNotAdvance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newTwoGroupReadFixture(t)

	require.NoError(t, f.onePhase(t, 2, 5, 10, "b-k", "old"))
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-k", "x"))

	for _, ts := range []uint64{31, 1 << 40, ^uint64(0)} {
		_, err := f.shards.GetAt(ctx, []byte("b-k"), ts)
		require.NoError(t, err)
		require.Equal(t, uint64(10), f.stores[2].LastCommitTS(), "ts %d advanced the watermark", ts)
	}
}

func TestWatermarkAdvanceCodec(t *testing.T) {
	t.Parallel()
	ts, ok, err := DecodeWatermarkAdvance(EncodeWatermarkAdvance(42))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(42), ts)

	cases := []struct {
		name    string
		payload []byte
		ok      bool
	}{
		{name: "empty", payload: nil, ok: false},
		{name: "other opcode", payload: []byte{raftEncodeBackup, 1}, ok: false},
		{name: "short body", payload: []byte{raftEncodeWatermarkAdvance, 1, 2}, ok: true},
		{name: "zero", payload: EncodeWatermarkAdvance(0), ok: true},
		{name: "read-latest sentinel", payload: EncodeWatermarkAdvance(^uint64(0)), ok: true},
	}
	for _, tc := range cases {
		_, ok, err := DecodeWatermarkAdvance(tc.payload)
		require.Equal(t, tc.ok, ok, tc.name)
		if tc.ok {
			require.ErrorIs(t, err, ErrInvalidWatermarkAdvance, tc.name)
		} else {
			require.NoError(t, err, tc.name)
		}
	}
}

func TestValidateForwardedAdminPayloadAcceptsWatermarkAdvance(t *testing.T) {
	t.Parallel()
	require.NoError(t, ValidateForwardedAdminPayload(EncodeWatermarkAdvance(7)))
	require.ErrorIs(t, ValidateForwardedAdminPayload(EncodeWatermarkAdvance(0)), ErrInvalidWatermarkAdvance)
}

// The advance raises the watermark without writing a version, never lowers
// it, and makes the HLC issue above the advanced value.
func TestApplyWatermarkAdvance(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	clock := NewHLC()
	fsm := NewKvFSMWithHLC(st, clock)

	ts := clock.Current() + 1<<hlcLogicalBits
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts)))
	require.Equal(t, ts, st.LastCommitTS())
	require.Greater(t, clock.Next(), ts)
	exported, err := st.ExportVersions(context.Background(), store.ExportVersionsOptions{MaxVersions: 10})
	require.NoError(t, err)
	require.Empty(t, exported.Versions, "the advance must not write a version")

	// Replay and a lower advance leave the watermark where it is.
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts)))
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts-1)))
	require.Equal(t, ts, st.LastCommitTS())

	resp := fsm.Apply(EncodeWatermarkAdvance(0))
	respErr, ok := resp.(error)
	require.True(t, ok)
	require.ErrorIs(t, respErr, ErrInvalidWatermarkAdvance)
	require.Equal(t, ts, st.LastCommitTS())
}

func TestReadWatermarkAdvanceAdmissible(t *testing.T) {
	t.Parallel()
	const nowMs = int64(1_800_000_000_000)
	bound := uint64(nowMs + readWatermarkAdvanceHorizonMs)
	require.True(t, ReadWatermarkAdvanceAdmissible(nowMs, uint64(nowMs)<<hlcLogicalBits))
	require.True(t, ReadWatermarkAdvanceAdmissible(nowMs, bound<<hlcLogicalBits|0xffff))
	require.False(t, ReadWatermarkAdvanceAdmissible(nowMs, (bound+1)<<hlcLogicalBits))
}

// Accepted advances must not widen the bound for the next one: a bound taken
// from the clock or ceiling the advance itself raises would let repeated
// requests staircase the watermark arbitrarily far ahead.
func TestReadWatermarkAdvanceAdmissionDoesNotStaircase(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	clock := NewHLC()
	fsm := NewKvFSMWithHLC(st, clock)

	nowMs := time.Now().UnixMilli()
	ts := uint64(nowMs+readWatermarkAdvanceHorizonMs) << hlcLogicalBits
	require.True(t, ReadWatermarkAdvanceAdmissible(nowMs, ts))
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts)))
	next := ts + uint64(hlcPhysicalWindowMs)<<hlcLogicalBits
	require.False(t, ReadWatermarkAdvanceAdmissible(nowMs, next))
}

// A replica that cannot persist a committed advance must stop applying
// rather than advance its applied index past it: its peers fence one-phase
// writes at or below the advance and it would not, diverging the data.
func TestApplyWatermarkAdvanceHaltsOnPersistFailure(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	fsm := NewKvFSMWithHLC(failingRaftApplyStore{MVCCStore: st}, NewHLC())

	resp := fsm.Apply(EncodeWatermarkAdvance(42))
	require.Error(t, haltApplyOf(resp))
}

type failingRaftApplyStore struct {
	store.MVCCStore
}

func (failingRaftApplyStore) ApplyMutationsRaftAt(context.Context, []*store.KVPairMutation, [][]byte, uint64, uint64, uint64) error {
	return errors.New("disk full")
}

// After a restart the engine's cold-start duplicate skip drops committed
// entries past the snapshot unless they are classified volatile. The store
// reopens with the advanced watermark and the HLC observes it, so the
// advance must replay to restore the ceiling it raised, or every fenced
// allocation is refused.
func TestWatermarkAdvanceReplayRestoresCeiling(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	first := NewHLC()
	first.SetPhysicalCeiling(time.Now().UnixMilli() + hlcPhysicalWindowMs)
	ts := (first.Next()>>hlcLogicalBits+2*uint64(hlcPhysicalWindowMs))<<hlcLogicalBits | 5
	require.Nil(t, NewKvFSMWithHLC(st, first).Apply(EncodeWatermarkAdvance(ts)))

	// Restart: a fresh HLC whose ceiling comes from the lease horizon only.
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().UnixMilli() + hlcPhysicalWindowMs)
	fsm := NewKvFSMWithHLC(st, clock)
	classifier, ok := fsm.(raftengine.VolatileEntryClassifier)
	require.True(t, ok)
	require.True(t, classifier.IsVolatileOnlyPayload(EncodeWatermarkAdvance(ts)))
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts)))
	require.Equal(t, ts, st.LastCommitTS())
	next, err := clock.NextFenced()
	require.NoError(t, err)
	require.Greater(t, next, ts)
}

// Until every replica understands the advance entry, the operator leaves it
// off and reads behave as before.
func TestShardStoreReadWatermarkAdvanceIsOptIn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newTwoGroupReadFixture(t)
	f.shards = NewShardStore(f.shards.engine, f.groups)

	require.NoError(t, f.onePhase(t, 2, 5, 10, "b-k", "old"))
	require.NoError(t, f.onePhase(t, 1, 10, 30, "a-k", "x"))
	_, err := f.shards.GetAt(ctx, []byte("b-k"), f.shards.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, uint64(10), f.stores[2].LastCommitTS())
}

// An advance from a group whose clock runs ahead must not leave the HLC
// above its physical ceiling: fenced allocations floor at the ceiling and
// refuse anything above it, so observing the advance without raising the
// ceiling first would refuse every persistence timestamp on this replica
// until a lease renewal overtook it.
func TestApplyWatermarkAdvanceRaisesCeilingBeforeObserving(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	clock := NewHLC()
	fsm := NewKvFSMWithHLC(st, clock)

	clock.SetPhysicalCeiling(time.Now().UnixMilli() + hlcPhysicalWindowMs)
	ts := (clock.Next()>>hlcLogicalBits+2*uint64(hlcPhysicalWindowMs))<<hlcLogicalBits | 5
	require.Nil(t, fsm.Apply(EncodeWatermarkAdvance(ts)))

	next, err := clock.NextFenced()
	require.NoError(t, err)
	require.Greater(t, next, ts)
}

func TestStableSnapshotFencesGroupsBelowRemoteFloor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newTwoGroupReadFixture(t)
	require.NoError(t, f.onePhase(t, 1, 5, 10, "a-k", "old"))
	require.NoError(t, f.onePhase(t, 2, 5, 15, "b-k", "other"))

	groups := map[uint64]struct{}{1: {}, 2: {}}
	const remoteFloor = uint64(30)
	require.Less(t, f.shards.LastCommitTS(), remoteFloor)
	f.shards.readWatermarkAdvance = false
	require.ErrorIs(t, f.shards.fenceReadSnapshotGroups(ctx, groups, remoteFloor), ErrReadWatermarkAdvanceRequired)
	require.Equal(t, uint64(15), f.shards.LastCommitTS())

	f.shards.WithReadWatermarkAdvance()
	activateSnapshotTestCommitFence(t, f, 1)
	activateSnapshotTestCommitFence(t, f, 2)
	require.NoError(t, f.shards.fenceReadSnapshotGroups(ctx, groups, remoteFloor))
	for id := range groups {
		require.Equal(t, remoteFloor, f.stores[id].LastCommitTS())
	}
	require.ErrorIs(t, f.onePhase(t, 1, 10, 20, "a-k", "late"), store.ErrWriteConflict)
	got, err := f.shards.GetAt(ctx, []byte("a-k"), remoteFloor)
	require.NoError(t, err)
	require.Equal(t, "old", string(got))
}

func TestLatestStableTargetsFencesBeforeIssuingSnapshot(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	item := store.ListItemKey([]byte("a-list"), 0)
	require.NoError(t, f.onePhase(t, 1, 5, 10, string(item), "before"))
	require.NoError(t, f.onePhase(t, 2, 5, 30, "b-k", "other"))
	request := NewReadRequest(t.Context(), nil, f.shards, nil)
	defer request.Close()
	targets := []ReadFenceTarget{{GroupID: 1}, {GroupID: 2}}

	f.shards.readWatermarkAdvance = false
	_, err := request.LatestStableTargets(request.Context(), "test stable snapshot", targets)
	require.ErrorIs(t, err, ErrReadWatermarkAdvanceRequired)
	require.Equal(t, uint64(10), f.stores[1].LastCommitTS())

	f.shards.WithReadWatermarkAdvance()
	activateSnapshotTestCommitFence(t, f, 1)
	activateSnapshotTestCommitFence(t, f, 2)
	snapshot, err := request.LatestStableTargets(request.Context(), "test stable snapshot", targets)
	require.NoError(t, err)
	require.Equal(t, uint64(30), snapshot.Timestamp())
	require.Equal(t, snapshot.Timestamp(), f.stores[1].LastCommitTS())
	before, err := f.stores[1].GetAt(t.Context(), item, snapshot.Timestamp())
	require.NoError(t, err)
	require.Equal(t, "before", string(before))

	coord := NewShardedCoordinator(f.shards.engine, f.groups, 2, NewHLC(), f.shards)
	_, err = coord.dispatchMultiShardTxn(t.Context(), 10, 20, 0, []byte("b-primary"), map[uint64][]*pb.Mutation{
		1: {{Op: pb.Op_PUT, Key: item, Value: []byte("late")}},
		2: {{Op: pb.Op_PUT, Key: []byte("b-primary"), Value: []byte("primary")}},
	}, []uint64{2, 1}, nil, 0, nil)
	require.ErrorIs(t, err, store.ErrWriteConflict)

	lateRawRequests := []*pb.Request{
		rawPut(20, string(item), "late raw write"),
		{Ts: 20, Mutations: []*pb.Mutation{{Op: pb.Op_DEL, Key: item}}},
		{Ts: 30, Mutations: []*pb.Mutation{{Op: pb.Op_DEL_PREFIX, Key: item}}},
	}
	for _, late := range lateRawRequests {
		_, err := f.groups[1].Txn.Commit(t.Context(), []*pb.Request{late})
		require.ErrorIs(t, err, store.ErrWriteConflict)
	}

	after, err := f.stores[1].GetAt(t.Context(), item, snapshot.Timestamp())
	require.NoError(t, err)
	require.Equal(t, before, after)
	_, err = f.stores[1].GetAt(t.Context(), txnLockKey(item), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestLatestStableTargetsRejectsMissingCommitTSFence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		activeGroup     uint64
		secondWatermark uint64
		legacyFence     bool
	}{
		{name: "missing on current group", activeGroup: 2, secondWatermark: 15},
		{name: "missing on lagging group", activeGroup: 1, secondWatermark: 15},
		{name: "missing with equal watermarks", activeGroup: 2, secondWatermark: 30},
		{name: "original fence with equal watermarks", activeGroup: 1, secondWatermark: 30, legacyFence: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newTwoGroupReadFixture(t)
			require.NoError(t, f.onePhase(t, 1, 5, 30, "a-k", "first"))
			require.NoError(t, f.onePhase(t, 2, 5, tc.secondWatermark, "b-k", "second"))
			activateSnapshotTestCommitFence(t, f, tc.activeGroup)
			if tc.legacyFence {
				result, err := f.groups[2].Proposer().Propose(t.Context(), EncodeCommitTSFenceActivation())
				require.NoError(t, err)
				require.Nil(t, result.Response)
			}

			request := NewReadRequest(t.Context(), nil, f.shards, nil)
			defer request.Close()
			targets := []ReadFenceTarget{{GroupID: 1}, {GroupID: 2}}
			_, err := request.LatestStableTargets(request.Context(), "test stable snapshot", targets)
			require.ErrorIs(t, err, ErrSnapshotCommitTSFenceRequired)
			require.Equal(t, tc.secondWatermark, f.stores[2].LastCommitTS(),
				"all markers must be checked before any advance")
		})
	}
}

func activateSnapshotTestCommitFence(t *testing.T, f *twoGroupReadFixture, groupID uint64) {
	t.Helper()
	result, err := f.groups[groupID].Proposer().Propose(t.Context(), EncodePrefixCommitTSFenceActivation())
	require.NoError(t, err)
	require.Nil(t, result.Response)
	require.Eventually(t, func() bool {
		active, err := PrefixCommitTSFenceEnabled(t.Context(), f.stores[groupID])
		return err == nil && active
	}, time.Second, 10*time.Millisecond)
}

func BenchmarkStableSnapshotAtAppliedWatermarks(b *testing.B) {
	ctx := b.Context()
	first, second := store.NewMVCCStore(), store.NewMVCCStore()
	b.Cleanup(func() { _ = first.Close(); _ = second.Close() })
	const ts = 30
	for _, st := range []store.MVCCStore{first, second} {
		require.NoError(b, st.PutAt(ctx, commitTSFenceEnabledKey, []byte{byte(prefixCommitTSFenceVersion)}, ts, 0))
	}
	groups := map[uint64]*ShardGroup{
		1: {Engine: watermarkFollowerEngine{}, Store: first},
		2: {Engine: watermarkFollowerEngine{}, Store: second},
	}
	shards := NewShardStore(nil, groups).WithReadWatermarkAdvance()
	targets := map[uint64]struct{}{1: {}, 2: {}}
	b.ReportAllocs()
	for b.Loop() {
		if err := shards.fenceReadSnapshotGroups(ctx, targets, ts); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDecidedSecondaryCommitSurvivesSnapshotFenceActivation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newTwoGroupReadFixture(t)
	const startTS, commitTS, readTS = 10, 20, 30
	primary := []byte("a-primary")
	item := store.ListItemKey([]byte("b-list"), 0)
	require.NoError(t, f.onePhase(t, 2, 0, 5, string(item), "before"))

	for id, key := range map[uint64][]byte{1: primary, 2: item} {
		_, err := f.groups[id].Txn.Commit(ctx, []*pb.Request{
			makePrepareRequest(startTS, key, []byte("after"), primary),
		})
		require.NoError(t, err)
	}
	commit := func(id uint64, key []byte) {
		t.Helper()
		_, err := f.groups[id].Txn.Commit(ctx, []*pb.Request{{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Ts:    startTS,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{
					PrimaryKey: primary, CommitTS: commitTS,
				})},
				{Op: pb.Op_PUT, Key: key},
			},
		}})
		require.NoError(t, err)
	}

	commit(1, primary)
	for id := range f.groups {
		activateSnapshotTestCommitFence(t, f, id)
		_, err := f.shards.AdvanceReadWatermarkForGroup(ctx, id, readTS)
		require.NoError(t, err)
	}

	commit(2, item)
	commit(2, item)
	value, err := f.stores[2].GetAt(ctx, item, readTS)
	require.NoError(t, err)
	require.Equal(t, "after", string(value))
	value, err = f.stores[2].GetAt(ctx, item, commitTS-1)
	require.NoError(t, err)
	require.Equal(t, "before", string(value), "recovery must use the original committed timestamp")
	_, err = f.stores[2].GetAt(ctx, txnLockKey(item), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
