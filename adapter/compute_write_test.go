package adapter

import (
	"bytes"
	"context"
	"io"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/kvtest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

type computeWriteFixture struct {
	*localAdapterCoordinator
	now        atomic.Int64
	routes     *distribution.Engine
	blocked    atomic.Bool
	dispatches atomic.Int32
	reader     pb.ComputeReadClient
	writer     pb.ComputeWriteClient
	tracker    *kv.ActiveTimestampTracker
}

func (f *computeWriteFixture) LeaseReadTime(context.Context) (time.Time, error) {
	return time.UnixMilli(f.now.Load()), nil
}

func (f *computeWriteFixture) Dispatch(ctx context.Context, op *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	f.dispatches.Add(1)
	reply, err := f.localAdapterCoordinator.Dispatch(ctx, op)
	return reply, errors.WithStack(err)
}

func writeFixture(t testing.TB) *computeWriteFixture {
	t.Helper()
	return admittedWriteFixture(t, nil)
}

func admittedWriteFixture(t testing.TB, admission RequestAdmission) *computeWriteFixture {
	t.Helper()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	routes := distribution.NewEngineWithDefaultRoute()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	shards := kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{1: {Store: st, Engine: &redisIndexTestEngine{}}})
	f := &computeWriteFixture{
		localAdapterCoordinator: newLocalAdapterCoordinatorWithOptions(st, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, ValidateReadKeys: true}),
		tracker:                 kv.NewActiveTimestampTracker(),
	}
	f.routes = routes
	f.now.Store(1000)
	t.Cleanup(f.tracker.Close)
	policy, err := NewComputeReadPolicy("cache:")
	require.NoError(t, err)
	addr := grpctest.Serve(t, func(server *grpc.Server) {
		pb.RegisterComputeReadServer(server, NewComputeReadServer(policy, shards, f, f.tracker, nil))
		pb.RegisterComputeWriteServer(server, NewComputeWriteServer(policy, shards, f, f.tracker, admission, f.blocked.Load))
	})
	conn := grpctest.Dial(t, addr, grpc.WithDisableRetry())
	f.reader = pb.NewComputeReadClient(conn)
	f.writer = pb.NewComputeWriteClient(conn)
	return f
}

func (f *computeWriteFixture) open(t *testing.T, key []byte) pb.ComputeWrite_MutateClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), ComputeTimeout)
	t.Cleanup(cancel)
	stream, err := f.writer.Mutate(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Project{Project: redisWritePlan(key)}}))
	reply, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, reply.GetProjection())
	return stream
}

func finishWrite(t *testing.T, stream pb.ComputeWrite_MutateClient, d *pb.ComputeDecision) pb.ComputeWriteResponse_Outcome {
	t.Helper()
	require.NoError(t, stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Decision{Decision: d}}))
	require.NoError(t, stream.CloseSend())
	receipt, err := stream.Recv()
	require.NoError(t, err)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	return receipt.GetOutcome()
}

func TestComputeWriteReplace(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	key := []byte("cache:binary")
	stream := f.open(t, key)
	require.NotZero(t, f.tracker.Oldest())
	value := []byte{0, 0xff, '\r', '\n'}
	outcome := finishWrite(t, stream, &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr(value, nil)})
	require.Equal(t, pb.ComputeWriteResponse_COMMITTED, outcome)
	require.EqualValues(t, 1, f.dispatches.Load())
	require.Zero(t, f.tracker.Oldest())
	reply := RedisComputeCommand(t.Context(), f.reader, [][]byte{[]byte("GET"), key})
	require.Equal(t, "$4\r\n\x00\xff\r\n\r\n", string(reply))
}

func TestComputeWriteCollectionCleanup(t *testing.T) {
	t.Parallel()
	key := []byte("cache:items")
	user := []byte("cache:items2")
	list, err := store.MarshalListMeta(store.ListMeta{ExpireAt: 1})
	require.NoError(t, err)
	delta := store.MarshalListMetaDelta(store.ListMetaDelta{})
	collision := store.LegacyListMetaDeltaKey(key, 2, 1)
	stream, err := store.MarshalStreamMeta(store.StreamMeta{Length: 1})
	require.NoError(t, err)
	blob, err := marshalHashValue(redisHashValue{"f": "v"})
	require.NoError(t, err)
	legacyStream, err := marshalStreamValue(redisStreamValue{})
	require.NoError(t, err)
	entry, err := marshalStreamEntry(newRedisStreamEntry("1-1", []string{"a", "b"}))
	require.NoError(t, err)
	field := []byte("f")
	for _, tc := range []struct {
		name string
		rows map[string][]byte
	}{
		{"expired list", map[string][]byte{
			string(store.ListMetaKey(key)):                  list,
			string(store.ListMetaDeltaKey(key, 1, 0)):       delta,
			string(store.LegacyListMetaDeltaKey(key, 1, 0)): delta,
			string(store.ListItemKey(key, 3)):               field,
			string(store.ListClaimKey(key, 4)):              field,
		}},
		{"hash", map[string][]byte{string(store.HashFieldKey(key, field)): field,
			string(store.HashMetaDeltaKey(key, 1, 0)): store.MarshalHashMetaDelta(store.HashMetaDelta{LenDelta: 1})}},
		{"set", map[string][]byte{string(store.SetMemberKey(key, field)): field}},
		{"sorted set", map[string][]byte{string(store.ZSetMemberKey(key, field)): store.MarshalZSetScore(1), string(store.ZSetScoreKey(key, 1, field)): field}},
		{"stream", map[string][]byte{string(store.StreamMetaKey(key)): stream, string(store.StreamEntryKey(key, 1, 1)): entry}},
		{"old blob", map[string][]byte{string(redisHashKey(key)): blob}},
		{"old stream", map[string][]byte{string(redisStreamKey(key)): legacyStream}},
		{"old list metadata", map[string][]byte{string(store.ListMetaKey(key)): list[:24]}},
		{"old stream metadata", map[string][]byte{string(store.StreamMetaKey(key)): stream[:24]}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := writeFixture(t)
			ctx := t.Context()
			unrelated := map[string][]byte{string(store.ListItemKey(user, 3)): field, string(collision): list, string(store.HashFieldKey(user, field)): field}
			for _, batch := range []map[string][]byte{tc.rows, unrelated} {
				for k, v := range batch {
					require.NoError(t, f.store.PutAt(ctx, []byte(k), v, 1, 0))
				}
			}
			require.Equal(t, pb.ComputeWriteResponse_COMMITTED, finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr(field, nil)}))
			for k := range tc.rows {
				_, err := f.store.GetAt(ctx, []byte(k), f.store.LastCommitTS())
				require.ErrorIs(t, err, store.ErrKeyNotFound, "old row %q", k)
			}
			for k, v := range unrelated {
				got, err := f.store.GetAt(ctx, []byte(k), f.store.LastCommitTS())
				require.NoError(t, err, "neighbor row %q", k)
				require.Equal(t, v, got)
			}
			require.Equal(t, pb.ComputeWriteResponse_COMMITTED, finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}))
			require.Equal(t, "$-1\r\n", string(RedisComputeCommand(ctx, f.reader, [][]byte{[]byte("GET"), key})))
		})
	}
}

func TestComputeWriteCleanupLimits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                          string
		count, fieldBytes, valueBytes int
		want                          pb.ComputeWriteResponse_Outcome
	}{
		{"full page boundary", 1024, 4, 1, pb.ComputeWriteResponse_COMMITTED},
		{"excess row", 1025, 4, 1, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
		{"key budget", 10, 55 << 10, 1, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
		{"read budget", 9, 4, 512 << 10, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := writeFixture(t)
			key := []byte("cache:wide")
			value := bytes.Repeat([]byte("x"), tc.valueBytes)
			row := func(i int) []byte {
				return store.HashFieldKey(key, strconv.AppendInt(make([]byte, tc.fieldBytes), int64(i), 10))
			}
			for i := range tc.count {
				require.NoError(t, f.store.PutAt(t.Context(), row(i), value, 1, 0))
			}
			require.Equal(t, tc.want, finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}))
			require.Zero(t, f.tracker.Oldest())
			for _, i := range []int{0, tc.count - 1} {
				got, err := f.store.GetAt(t.Context(), row(i), f.store.LastCommitTS())
				if tc.want == pb.ComputeWriteResponse_COMMITTED {
					require.ErrorIs(t, err, store.ErrKeyNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, value, got)
					require.Zero(t, f.dispatches.Load())
				}
			}
		})
	}
}

func TestComputeWriteGrantAndDeadline(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	key := []byte("cache:key")
	altered := redisWritePlan(key)
	altered.Probes[0].Key = redisTTLKey([]byte("other:owner"))
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		plan    *pb.ComputeReadRequest
		code    codes.Code
	}{
		{"unbounded", 0, redisWritePlan(key), codes.InvalidArgument},
		{"too long", time.Minute, redisWritePlan(key), codes.InvalidArgument},
		{"wrong owner", ComputeTimeout, redisWritePlan([]byte("other:key")), codes.PermissionDenied},
		{"altered probe", ComputeTimeout, altered, codes.PermissionDenied},
		{"read plan", ComputeTimeout, redisGetPlan(key), codes.PermissionDenied},
		{"unsupported layout", ComputeTimeout, &pb.ComputeReadRequest{Version: 2}, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.timeout != 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			stream, err := f.writer.Mutate(ctx)
			require.NoError(t, err)
			err = stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Project{Project: tc.plan}})
			if err != nil {
				require.ErrorIs(t, err, io.EOF)
			}
			_, err = stream.Recv()
			require.Equal(t, tc.code, status.Code(err))
			require.Zero(t, f.tracker.Oldest())
			require.Zero(t, f.dispatches.Load())
		})
	}
}

func TestComputeWriteFailsClosed(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	key := []byte("cache:guard")
	expiry := time.UnixMilli(2000)
	record := encodeRedisStr([]byte("v"), &expiry)
	for _, d := range []*pb.ComputeDecision{
		{},
		{Kind: pb.ComputeDecision_Kind(100)},
		{Kind: pb.ComputeDecision_REPLACE, Record: []byte("legacy")},
		{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr(make([]byte, ComputeMaxValueBytes+1), nil)},
		{Kind: pb.ComputeDecision_REPLACE, Record: record, ValidBeforeMillis: 2000},
		{Kind: pb.ComputeDecision_REPLACE, Record: record, ExpiryIndex: encodeRedisTTL(expiry), ValidBeforeMillis: 2001},
		{Kind: pb.ComputeDecision_REPLACE, Record: record, ExpiryIndex: encodeRedisTTL(expiry.Add(time.Second)), ValidBeforeMillis: 2000},
		{Kind: pb.ComputeDecision_ERASE, Record: record},
		{Kind: pb.ComputeDecision_KEEP, ValidBeforeMillis: 1},
	} {
		require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, f.open(t, key), d))
	}
	valid := &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: record, ExpiryIndex: encodeRedisTTL(expiry), ValidBeforeMillis: 2000}
	stream := f.open(t, key)
	f.now.Store(2000)
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, stream, valid))
	stream = f.open(t, key)
	f.now.Store(1000)
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, stream, valid))
	stream = f.open(t, key)
	require.NoError(t, f.store.PutAt(t.Context(), key, []byte("concurrent"), 5, 0))
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, stream, valid))
	stream = f.open(t, key)
	f.blocked.Store(true)
	require.NoError(t, stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Decision{Decision: valid}}))
	require.NoError(t, stream.CloseSend())
	_, err := stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Zero(t, f.tracker.Oldest())
	require.Zero(t, f.dispatches.Load())
}

func TestComputeWriteInterleaving(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	key := []byte("cache:lock")
	first, second := f.open(t, key), f.open(t, key)
	d := &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr([]byte("one"), nil)}
	require.Equal(t, pb.ComputeWriteResponse_COMMITTED, finishWrite(t, first, d))
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, second, d))
	keep, erase := f.open(t, key), f.open(t, key)
	require.NoError(t, f.routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 2, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, erase, &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}))
	require.Equal(t, pb.ComputeWriteResponse_REJECTED, finishWrite(t, keep, &pb.ComputeDecision{Kind: pb.ComputeDecision_KEEP}))
	require.EqualValues(t, 1, f.dispatches.Load())
	require.Zero(t, f.tracker.Oldest())
}

func TestComputeWriteFramingAndSlots(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	key := []byte("cache:session")
	request := &pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Decision{Decision: &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}}}
	stream := f.open(t, key)
	require.NoError(t, stream.Send(request))
	require.NoError(t, stream.Send(request))
	_, err := stream.Recv()
	require.Error(t, err)
	require.Zero(t, f.tracker.Oldest())
	ctx, cancel := context.WithTimeout(t.Context(), ComputeTimeout)
	defer cancel()
	stream, err = f.writer.Mutate(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(request))
	_, err = stream.Recv()
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	streams := make([]pb.ComputeWrite_MutateClient, maxComputeWrites)
	for i := range streams {
		streams[i] = f.open(t, key)
	}
	extra, err := f.writer.Mutate(ctx)
	require.NoError(t, err)
	_, err = extra.Recv()
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	for _, s := range streams {
		require.NoError(t, s.CloseSend())
		_, err = s.Recv()
		require.Error(t, err)
	}
	require.Zero(t, f.tracker.Oldest())
	require.Zero(t, f.dispatches.Load())
}

func TestComputeWriteMissingHalfClose(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), ComputeTimeout)
	defer cancel()
	stream, err := f.writer.Mutate(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Project{Project: redisWritePlan([]byte("cache:k"))}}))
	_, err = stream.Recv()
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Decision{Decision: &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}}}))
	cancel()
	_, err = stream.Recv()
	require.Error(t, err)
	require.Eventually(t, func() bool { return f.tracker.Oldest() == 0 }, ComputeTimeout, 10*time.Millisecond)
	require.Zero(t, f.dispatches.Load())
}

func TestComputeWriteLostAdmissionAfterCommit(t *testing.T) {
	t.Parallel()
	var joined atomic.Bool
	f := admittedWriteFixture(t, func(ctx context.Context) (RequestOwnership, error) {
		o := &redisTestOwnership{ctx: ctx}
		o.onFinish = func() { o.revoked.Store(true) }
		return &joinedComputeOwner{redisTestOwnership: o, joined: &joined}, nil
	})
	client := RedisComputeClient{Read: f.reader, Write: f.writer}
	out, closeSession := client.Command(t.Context(), commandArgs("INCR", "cache:counter"))
	require.True(t, closeSession)
	require.True(t, bytes.HasPrefix(out, []byte("-UNKNOWN ")), string(out))
	require.True(t, joined.Load())
	require.Zero(t, f.tracker.Oldest())
	require.EqualValues(t, 1, f.dispatches.Load())
	out, closeSession = client.Command(t.Context(), commandArgs("GET", "cache:counter"))
	require.False(t, closeSession)
	require.Equal(t, "$1\r\n1\r\n", string(out))
}

type joinedComputeOwner struct {
	*redisTestOwnership
	joined *atomic.Bool
}

func (o *joinedComputeOwner) CancelAndJoin() {
	o.redisTestOwnership.CancelAndJoin()
	o.joined.Store(true)
}

func TestComputeWriteRejectsMalformedCleanup(t *testing.T) {
	t.Parallel()
	key := []byte("cache:corrupt")
	wrongID, err := marshalStreamEntry(newRedisStreamEntry("2-1", []string{"a", "b"}))
	require.NoError(t, err)
	for _, row := range [][]byte{
		append(store.ListClaimScanPrefix(key), 0),
		append(store.ListMetaDeltaScanPrefix(key), 0),
		append(store.StreamEntryScanPrefix(key), 0),
		store.StreamEntryKey(key, 1, 1),
		store.StreamEntryKey(key, 1, 2),
		store.ZSetMemberKey(key, []byte("a")),
		append(store.ZSetScoreScanPrefix(key), 0),
		append(store.HashMetaDeltaScanPrefix(key), 0),
		store.HashMetaDeltaKey(key, 1, 1),
	} {
		t.Run(string(row), func(t *testing.T) {
			f := writeFixture(t)
			ctx := t.Context()
			// The field makes the presence probe succeed without decoding deltas.
			field := store.HashFieldKey(key, []byte("a"))
			require.NoError(t, f.store.PutAt(ctx, field, []byte("v"), 1, 0))
			raw := []byte("bad")
			if bytes.Equal(row, store.StreamEntryKey(key, 1, 2)) {
				raw = wrongID
			}
			require.NoError(t, f.store.PutAt(ctx, row, raw, 1, 0))
			outcome := finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE})
			require.Equal(t, pb.ComputeWriteResponse_REJECTED, outcome)
			require.Zero(t, f.dispatches.Load())
			unchanged, err := f.store.GetAt(ctx, field, f.store.LastCommitTS())
			require.NoError(t, err)
			require.Equal(t, []byte("v"), unchanged)
		})
	}
}

func TestComputeWriteMalformedCollectionAnchor(t *testing.T) {
	t.Parallel()
	key := []byte("cache:broken")
	for _, anchor := range [][]byte{
		store.ListMetaKey(key), store.HashMetaKey(key), store.SetMetaKey(key), store.ZSetMetaKey(key), store.StreamMetaKey(key),
		redisHashKey(key), redisSetKey(key), redisZSetKey(key), redisStreamKey(key),
	} {
		t.Run(string(anchor), func(t *testing.T) {
			f := writeFixture(t)
			require.NoError(t, f.store.PutAt(t.Context(), anchor, []byte("bad"), 1, 0))
			outcome := finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr([]byte("new"), nil)})
			require.Equal(t, pb.ComputeWriteResponse_REJECTED, outcome)
			require.Zero(t, f.dispatches.Load())
			raw, err := f.store.GetAt(t.Context(), anchor, f.store.LastCommitTS())
			require.NoError(t, err)
			require.Equal(t, []byte("bad"), raw)
			_, err = f.store.GetAt(t.Context(), redisStrKey(key), f.store.LastCommitTS())
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		})
	}
}

func TestComputeWriteCollectionAnchorBudgets(t *testing.T) {
	t.Parallel()
	key := []byte("cache:field")
	meta := store.HashMetaKey(key)
	blob := redisHashKey(key)
	for _, tc := range []struct {
		name               string
		anchor             []byte
		fields, sizeOffset int
		want               pb.ComputeWriteResponse_Outcome
	}{
		{"fields and base", meta, 1023, 0, pb.ComputeWriteResponse_COMMITTED},
		{"extra base", meta, 1024, 0, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
		{"extra blob", blob, 1024, 0, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
		{"exact byte limit", meta, 1, 0, pb.ComputeWriteResponse_COMMITTED},
		{"over by base", meta, 1, 1, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
		{"over by blob", blob, 1, 1, pb.ComputeWriteResponse_LIMIT_EXCEEDED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := writeFixture(t)
			ctx := t.Context()
			raw := store.MarshalHashMeta(store.HashMeta{Len: int64(tc.fields)})
			if bytes.Equal(tc.anchor, blob) {
				var err error
				raw, err = marshalHashValue(redisHashValue{"older": "v"})
				require.NoError(t, err)
			}
			require.NoError(t, f.store.PutAt(ctx, tc.anchor, raw, 1, 0))
			for i := range tc.fields {
				field := []byte(strconv.Itoa(i))
				if tc.fields == 1 {
					field = make([]byte, (512<<10)-len(tc.anchor)-len(store.HashFieldScanPrefix(key))+tc.sizeOffset)
				}
				require.NoError(t, f.store.PutAt(ctx, store.HashFieldKey(key, field), []byte("v"), 1, 0))
			}
			out := finishWrite(t, f.open(t, key), &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE})
			require.Equal(t, tc.want, out)
			if tc.want == pb.ComputeWriteResponse_LIMIT_EXCEEDED {
				require.Zero(t, f.dispatches.Load())
				value, err := f.store.GetAt(ctx, tc.anchor, f.store.LastCommitTS())
				require.NoError(t, err)
				require.Equal(t, raw, value)
			}
		})
	}
}

// A decision must survive the wire format and remain readable by the
// combined adapter. Neither an altered index nor unknown flags are canonical.
func TestComputeWriteReplacementRoundTrip(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		value := rapid.SliceOf(rapid.Byte()).Draw(t, "value")
		var ttl *time.Time
		if rapid.Bool().Draw(t, "expires") {
			at := time.UnixMilli(rapid.Int64Min(1).Draw(t, "expiry"))
			ttl = &at
		}
		d := replaceComputeValue(value, ttl, nil).decision
		encoded, err := proto.Marshal(d)
		require.NoError(t, err)
		var decoded pb.ComputeDecision
		require.NoError(t, proto.Unmarshal(encoded, &decoded))
		require.True(t, validComputeDecision(&decoded))
		got, deadline, err := decodeRedisStr(decoded.Record)
		require.NoError(t, err)
		require.True(t, bytes.Equal(value, got))
		require.Equal(t, ttl, deadline)

		decoded.Record[redisStrBaseHeader-1] |= 0x80
		require.False(t, validComputeDecision(&decoded))
		decoded.Record[redisStrBaseHeader-1] &^= 0x80
		if ttl != nil {
			i := rapid.IntRange(0, len(decoded.ExpiryIndex)-1).Draw(t, "indexByte")
			decoded.ExpiryIndex[i] ^= 1
		} else {
			decoded.ExpiryIndex = encodeRedisTTL(time.UnixMilli(1))
		}
		require.False(t, validComputeDecision(&decoded))
	})
}
