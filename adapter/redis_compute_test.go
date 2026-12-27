package adapter

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type computeCall func(context.Context, *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error)

func (f computeCall) Project(ctx context.Context, plan *pb.ComputeReadRequest, _ ...grpc.CallOption) (*pb.ComputeReadResponse, error) {
	return f(ctx, plan)
}

type computeParityConn struct{ redisOwnedTestConn }

func (c *computeParityConn) WriteError(msg string) {
	c.WriteRaw(redcon.AppendError(nil, msg))
}

func TestRedisComputeParity(t *testing.T) {
	t.Parallel()
	server, st, leader := computeFixture(t)
	leader.sample = time.Now
	server.store = kv.NewShardStore(distribution.NewEngineWithDefaultRoute(), map[uint64]*kv.ShardGroup{
		1: {Store: st.MVCCStore, Engine: &redisIndexTestEngine{}},
	})
	local := NewRedisServer(nil, "", st, leader, nil, nil, WithRedisRequestAdmission(func(ctx context.Context) (RequestOwnership, error) {
		return &testRequestOwnership{ctx: ctx}, nil
	}))
	t.Cleanup(func() { require.NoError(t, local.Close()) })

	past := time.UnixMilli(1)
	future := time.Now().Add(time.Hour)
	hll, err := encodeRedisHLL(redisSetValue{}, nil)
	require.NoError(t, err)
	list, err := store.MarshalListMeta(store.ListMeta{})
	require.NoError(t, err)
	expiredList, err := store.MarshalListMeta(store.ListMeta{ExpireAt: 1})
	require.NoError(t, err)
	stream, err := store.MarshalStreamMeta(store.StreamMeta{Length: 1})
	require.NoError(t, err)
	expiredStream, err := store.MarshalStreamMeta(store.StreamMeta{Length: 1, ExpireAt: 1})
	require.NoError(t, err)
	const null = "$-1\r\n"
	const wrong = "-" + wrongTypeMessage + "\r\n"
	key := func(s string) []byte { return []byte("cache:" + s) }
	var ts uint64
	put := func(k, v []byte) {
		ts++
		require.NoError(t, st.PutAt(t.Context(), k, v, ts, 0))
	}
	put(redisStrKey(key("empty")), encodeRedisStr([]byte{}, nil))
	put(redisStrKey(key("\x00\xff")), encodeRedisStr([]byte{0xff, 0, 13, 10}, &future))
	put(redisStrKey(key("expired")), encodeRedisStr([]byte("hidden"), &past))
	put(redisStrKey(key("inline")), encodeRedisStr([]byte("new"), nil))
	put(redisTTLKey(key("inline")), encodeRedisTTL(past))
	put(key("bare"), []byte("old"))
	put(key("bare-expired"), bytes.Repeat([]byte("x"), ComputeMaxReplyBytes+1))
	put(redisTTLKey(key("bare-expired")), encodeRedisTTL(past))
	put(redisStrKey(key("legacy")), []byte("old"))
	put(redisTTLKey(key("legacy")), encodeRedisTTL(future))
	put(redisStrKey(key("legacy-expired")), []byte("old"))
	put(redisTTLKey(key("legacy-expired")), encodeRedisTTL(past))
	put(redisStrKey(key("deleted")), encodeRedisStr([]byte("hidden"), nil))
	ts++
	require.NoError(t, st.DeleteAt(t.Context(), redisStrKey(key("deleted")), ts))
	put(redisHLLKey(key("hll")), hll)
	put(store.ListMetaKey(key("list")), list)
	liveList, err := store.MarshalListMeta(store.ListMeta{ExpireAt: math.MaxInt64})
	require.NoError(t, err)
	put(store.ListMetaKey(key("list-stale-index")), liveList)
	put(redisTTLKey(key("list-stale-index")), encodeRedisTTL(past))
	put(store.ListMetaKey(key("expired-list")), expiredList)
	put(store.ListMetaDeltaKey(key("list-delta"), 1, 1), store.MarshalListMetaDelta(store.ListMetaDelta{}))
	put(store.ListMetaDeltaKey(key("expired-delta"), 1, 1), store.MarshalListMetaDelta(store.ListMetaDelta{}))
	put(redisTTLKey(key("expired-delta")), encodeRedisTTL(past))
	// Other owners' list metadata sorts before the only actual legacy
	// delta. It cannot establish presence or exhaust this key's budget.
	for _, name := range []string{"overlap", "list", "list-delta", "old-delta"} {
		for i := uint64(1); i <= store.MaxDeltaScanLimit+1; i++ {
			other := deltaLookingListMetaUserKeyAt(key(name), i, 0)
			put(store.ListMetaKey(other), list)
		}
	}
	put(store.LegacyListMetaDeltaKey(key("old-delta"), store.MaxDeltaScanLimit+2, 1), store.MarshalListMetaDelta(store.ListMetaDelta{}))
	put(append(store.LegacyListMetaDeltaScanPrefix(key("overlap")), 'x'), list)
	put(store.HashFieldKey(key("field"), []byte("a")), []byte("value"))
	put(store.HashMetaKey(key("expired-hash")), store.MarshalHashMeta(store.HashMeta{Len: 1, ExpireAt: 1}))
	put(store.HashMetaKey(key("hash")), store.MarshalHashMeta(store.HashMeta{Len: 1}))
	put(store.SetMetaKey(key("empty-set")), store.MarshalSetMeta(store.SetMeta{Len: 1}))
	put(store.SetMetaDeltaKey(key("empty-set"), 2, 0), store.MarshalSetMetaDelta(store.SetMetaDelta{LenDelta: -1}))
	put(store.ZSetMetaDeltaKey(key("zset-delta"), 1, 0), store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: 1}))
	put(store.StreamMetaKey(key("stream")), stream)
	put(store.StreamMetaKey(key("expired-stream")), expiredStream)
	put(redisHashKey(key("blob")), []byte("legacy"))
	put(redisSetKey(key("expired-blob")), []byte("legacy"))
	put(redisTTLKey(key("expired-blob")), encodeRedisTTL(past))

	for _, tc := range []struct{ key, want string }{
		{"missing", null}, {"empty", "$0\r\n\r\n"}, {"\x00\xff", "$4\r\n\xff\x00\r\n\r\n"},
		{"expired", null}, {"inline", "$3\r\nnew\r\n"}, {"bare", "$3\r\nold\r\n"},
		{"bare-expired", null}, {"legacy", "$3\r\nold\r\n"}, {"legacy-expired", null},
		{"deleted", null}, {"hll", null}, {"list", wrong}, {"expired-list", null},
		{"list-stale-index", wrong},
		{"list-delta", wrong}, {"expired-delta", null}, {"old-delta", wrong}, {"overlap", null}, {"field", wrong},
		{"expired-hash", null}, {"hash", wrong}, {"empty-set", null}, {"zset-delta", wrong},
		{"stream", wrong}, {"expired-stream", null}, {"blob", wrong}, {"expired-blob", null},
	} {
		t.Run(tc.key, func(t *testing.T) {
			k := key(tc.key)
			conn := &computeParityConn{}
			local.dispatchCommand(conn, cmdGet, local.get, redcon.Command{Args: [][]byte{[]byte(cmdGet), k}}, time.Now())
			combined := conn.raw.String()
			require.Equal(t, tc.want, combined)
			result := RedisComputeCommand(t.Context(), computeCall(server.Project), [][]byte{[]byte("gEt"), k})
			require.Equal(t, combined, string(result))
		})
	}
}

func TestRedisComputeBareReadBudget(t *testing.T) {
	t.Parallel()
	server, _, leader := computeFixture(t)
	disk, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, disk.Close()) })
	server.store = kv.NewShardStore(distribution.NewEngineWithDefaultRoute(), map[uint64]*kv.ShardGroup{
		1: {Store: disk, Engine: &redisIndexTestEngine{}},
	})
	key := []byte("cache:large\x00\xff")
	require.NoError(t, disk.PutAt(t.Context(), key, bytes.Repeat([]byte("x"), ComputeMaxReplyBytes+1), 1, 0))
	require.NoError(t, disk.PutAt(t.Context(), redisTTLKey(key), encodeRedisTTL(time.UnixMilli(1000)), 2, 0))
	for _, tc := range []struct {
		now  int64
		want string
	}{
		{999, "-ERR storage read limit exceeded\r\n"},
		{1000, "$-1\r\n"},
		{1001, "$-1\r\n"},
	} {
		leader.sample = func() time.Time { return time.UnixMilli(tc.now) }
		reply := RedisComputeCommand(t.Context(), computeCall(server.Project), [][]byte{[]byte("GET"), key})
		require.Equal(t, tc.want, string(reply), "leader instant %d", tc.now)
	}

	// A malformed index cannot establish expiry or suppress a read.
	require.NoError(t, disk.PutAt(t.Context(), key, []byte("old"), 3, 0))
	require.NoError(t, disk.PutAt(t.Context(), redisTTLKey(key), []byte("bad"), 4, 0))
	reply, err := server.Project(t.Context(), redisGetPlan(key))
	require.NoError(t, err)
	data, ok := validateProjection(redisGetPlan(key), reply)
	require.True(t, ok)
	require.True(t, data.has(key))
}

func TestRedisComputeLeaderTime(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:ttl")
	for i, millis := range []int64{1001, 1000, 999} {
		ttl := time.UnixMilli(millis)
		require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), encodeRedisStr([]byte("v"), &ttl), uint64(i+1), 0))
		reply := RedisComputeCommand(t.Context(), computeCall(server.Project), [][]byte{[]byte("GET"), key})
		if millis > 1000 {
			require.Equal(t, "$1\r\nv\r\n", string(reply))
		} else {
			require.Equal(t, "$-1\r\n", string(reply))
		}
	}
}

func TestRedisComputeRejectsCommands(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"", "SET k v", "PING", "get", "GET a b", "EVAL return", "GET " + strings.Repeat("x", ComputeMaxKeyBytes+1)} {
		reply := RedisComputeCommand(t.Context(), nil, bytes.Fields([]byte(input)))
		require.True(t, bytes.HasPrefix(reply, []byte("-ERR ")), "%q", reply)
	}
}

func TestRedisComputeRejectsIncompleteRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		results []*pb.ComputeResult
		version uint32
		code    codes.Code
		want    string
	}{
		{nil, computeLayoutVersion, codes.OK, "-ERR"},
		{[]*pb.ComputeResult{{}, {Found: true}}, computeLayoutVersion, codes.OK, "-ERR"},
		{[]*pb.ComputeResult{{}, {Found: true, Values: [][]byte{{}}}, {}}, computeLayoutVersion, codes.OK, "-ERR"},
		{nil, computeLayoutVersion + 1, codes.OK, "-ERR"},
		{nil, 0, codes.Unimplemented, "-ERR"},
		{nil, 0, codes.FailedPrecondition, "-ERR"},
		{nil, 0, codes.PermissionDenied, "-NOPERM"},
		{nil, 0, codes.Unavailable, "-TRYAGAIN"},
		{nil, 0, codes.ResourceExhausted, "-TRYAGAIN"},
		{nil, 0, codes.OutOfRange, "-ERR"},
	} {
		t.Run(fmt.Sprint(tc.code, tc.version), func(t *testing.T) {
			calls := 0
			client := computeCall(func(ctx context.Context, _ *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error) {
				calls++
				_, ok := ctx.Deadline()
				require.True(t, ok)
				return &pb.ComputeReadResponse{Version: tc.version, UnixMillis: 1, Results: tc.results}, status.Error(tc.code, "sensitive details")
			})
			reply := string(RedisComputeCommand(t.Context(), client, [][]byte{[]byte("GET"), []byte("cache:k")}))
			require.Equal(t, 1, calls)
			require.True(t, strings.HasPrefix(reply, tc.want+" "), reply)
			require.NotContains(t, reply, "sensitive")
		})
	}
}
