package adapter

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type redisReadLeaseProbe struct {
	stubAdapterCoordinator
	events    []string
	deadlines []time.Time
	fail      func(context.Context, string) error
}

func (c *redisReadLeaseProbe) EngineGroupIDForKey(key []byte) uint64 {
	if string(key) == string(redisUserRouteKey([]byte("second"))) {
		return 2
	}
	return 1
}

func (c *redisReadLeaseProbe) record(ctx context.Context, name string) error {
	c.events = append(c.events, name)
	deadline, _ := ctx.Deadline()
	c.deadlines = append(c.deadlines, deadline)
	if c.fail != nil {
		return c.fail(ctx, name)
	}
	return ctx.Err()
}

func (c *redisReadLeaseProbe) LeaseReadForKey(ctx context.Context, key []byte) (uint64, error) {
	return 1, c.record(ctx, string(key))
}

func (c *redisReadLeaseProbe) LeaseReadAllGroups(ctx context.Context) error {
	return c.record(ctx, "all")
}

func (c *redisReadLeaseProbe) LinearizableRead(ctx context.Context) (uint64, error) {
	c.events = append(c.events, "snapshot")
	return 1, ctx.Err()
}

func newRedisReadLeaseServer(t *testing.T) (*RedisServer, *redisReadLeaseProbe) {
	t.Helper()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	coord := &redisReadLeaseProbe{stubAdapterCoordinator: stubAdapterCoordinator{clock: kv.NewHLC()}}
	s := NewRedisServer(nil, "", st, coord, nil, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s, coord
}

func runRedisReadLeaseCommand(t *testing.T, s *RedisServer, ctx context.Context, command string) []commandRecorderEntry {
	t.Helper()
	fields := strings.Fields(command)
	cmd := redcon.Command{}
	for _, field := range fields {
		cmd.Args = append(cmd.Args, []byte(field))
	}
	reply := new(commandRecorder)
	conn := &redisReadRequestConn{Conn: reply, ctx: ctx}
	handler := s.route[fields[0]]
	require.NotNil(t, handler)
	s.dispatchCommandDirect(conn, fields[0], handler, cmd, time.Now())
	return reply.writes
}

func TestRedisReadLeaseRefusalBeforeSnapshot(t *testing.T) {
	t.Parallel()
	cases := []string{
		"KEYS *", "SCAN 0", "DBSIZE", "GET k", "EXISTS k", "TYPE k", "TTL k", "PTTL k", "PFCOUNT k",
		"HGET k field", "HGETALL k", "HMGET k a b", "HEXISTS k field", "HLEN k",
		"LINDEX k 0", "LLEN k", "LPOS k x", "SCARD k", "SISMEMBER k member", "SMEMBERS k",
		"ZCARD k", "ZCOUNT k -inf +inf", "ZRANGE k 0 -1", "ZRANGEBYSCORE k -inf +inf", "ZREVRANGE k 0 -1", "ZREVRANGEBYSCORE k +inf -inf", "ZSCORE k member",
		"XLEN k", "XRANGE k - +", "XREVRANGE k + -", "XREAD STREAMS k 0-0", "XREAD STREAMS k $",
	}
	covered := map[string]bool{cmdLRange: true} // Its two fences are checked separately.
	for _, command := range cases {
		name := strings.Fields(command)[0]
		covered[name] = true
		t.Run(command, func(t *testing.T) {
			s, coord := newRedisReadLeaseServer(t)
			coord.fail = func(context.Context, string) error { return errors.New("owner lease refused") }
			writes := runRedisReadLeaseCommand(t, s, t.Context(), command)
			want := string(redisUserRouteKey([]byte("k")))
			if name == cmdKeys || name == cmdDBSize || name == cmdScan {
				want = "all"
			}
			require.Equal(t, []string{want}, coord.events)
			require.Len(t, coord.deadlines, 1)
			require.False(t, coord.deadlines[0].IsZero())
			require.LessOrEqual(t, time.Until(coord.deadlines[0]), redisDispatchTimeout)
			require.Len(t, writes, 1)
			require.Equal(t, "error", writes[0].op)
			require.Contains(t, writes[0].s, "owner lease refused")
		})
	}
	for _, spec := range redisCommandSpecs {
		if hasRedisCommandFlag(spec.Flags, redisCmdFlagReadonly) {
			require.True(t, covered[spec.Constant], spec.Constant)
		}
	}
}

func TestRedisReadLeaseMultiKey(t *testing.T) {
	t.Parallel()
	first := string(redisUserRouteKey([]byte("k")))
	second := string(redisUserRouteKey([]byte("second")))
	for _, command := range []string{"EXISTS k same second", "PFCOUNT k same second", "XREAD STREAMS k same second 0-0 0-0 0-0", "XREAD STREAMS k same second $ $ $"} {
		t.Run(command, func(t *testing.T) {
			s, coord := newRedisReadLeaseServer(t)
			coord.fail = func(_ context.Context, name string) error {
				if name == second {
					return errors.New("second lease refused")
				}
				return nil
			}
			writes := runRedisReadLeaseCommand(t, s, t.Context(), command)
			require.Equal(t, []string{first, second}, coord.events)
			require.Len(t, writes, 1)
			require.Equal(t, "error", writes[0].op)
			require.Contains(t, writes[0].s, "second lease refused")
		})
	}
}

func TestRedisReadLeaseXReadLiveDeadlineFailure(t *testing.T) {
	t.Parallel()
	for _, err := range []error{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "peer timeout")} {
		s, coord := newRedisReadLeaseServer(t)
		coord.fail = func(ctx context.Context, _ string) error {
			require.NoError(t, ctx.Err())
			return err
		}
		writes := runRedisReadLeaseCommand(t, s, t.Context(), "XREAD BLOCK 250 STREAMS k 0-0")
		require.Len(t, writes, 1)
		require.Equal(t, "error", writes[0].op)
		require.Len(t, coord.events, 1)
		reply := new(commandRecorder)
		require.True(t, s.xreadFinalTypeCheck(reply, xreadRequest{keys: [][]byte{[]byte("k")}}))
		require.Len(t, reply.writes, 1)
		require.Equal(t, "error", reply.writes[0].op)
	}
}

func TestRedisReadLeaseOrderAndDeadline(t *testing.T) {
	t.Parallel()
	for _, command := range []string{"HGET !redis|str|looks-like-a-key f", "EXISTS !redis|str|looks-like-a-key same second", "XREAD STREAMS !redis|str|looks-like-a-key 0-0", "SCARD !redis|str|looks-like-a-key", "ZCARD !redis|str|looks-like-a-key"} {
		t.Run(command, func(t *testing.T) {
			s, coord := newRedisReadLeaseServer(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			writes := runRedisReadLeaseCommand(t, s, ctx, command)
			require.NotEmpty(t, writes)
			require.NotEqual(t, "error", writes[0].op, writes)
			want := []string{string(redisUserRouteKey([]byte("!redis|str|looks-like-a-key")))}
			if strings.HasPrefix(command, "EXISTS") {
				want = append(want, string(redisUserRouteKey([]byte("second"))))
			}
			require.Len(t, coord.deadlines, len(want))
			for _, observed := range coord.deadlines {
				require.Equal(t, deadline, observed)
			}
			require.Equal(t, append(want, "snapshot"), coord.events)
		})
	}
}

func TestRedisReadLeaseCancellationStopsSnapshot(t *testing.T) {
	t.Parallel()
	for _, cmd := range []string{"HGET k f", "KEYS *", "XREAD STREAMS k 0-0"} {
		s, coord := newRedisReadLeaseServer(t)
		ctx, cancel := context.WithCancel(t.Context())
		coord.fail = func(context.Context, string) error { cancel(); return nil }
		writes := runRedisReadLeaseCommand(t, s, ctx, cmd)
		cancel()
		require.Len(t, writes, 1)
		require.Equal(t, "error", writes[0].op)
		require.Len(t, coord.events, 1)
		require.NotContains(t, coord.events, "snapshot")
	}
}

func TestRedisReadLeaseXReadRenewsAtEveryPoll(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := xreadRequest{keys: [][]byte{[]byte("k")}, afterIDs: []string{"$"}, count: 1}
	require.NoError(t, s.resolveXReadAfterIDs(ctx, &req))
	require.NotEqual(t, "$", req.afterIDs[0])
	result, err := s.xreadOnce(ctx, req)
	require.NoError(t, err)
	require.Empty(t, result)
	rejected := errors.New("lease changed")
	coord.fail = func(context.Context, string) error { return rejected }
	_, err = s.xreadOnce(ctx, req)
	require.ErrorIs(t, err, rejected)
	key := string(redisUserRouteKey([]byte("k")))
	require.Equal(t, []string{key, "snapshot", key, "snapshot", key}, coord.events)
}

func TestRedisReadLeaseForwardBeforeLocalProbe(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	coord.leaderSet = true
	coord.leader = false
	for _, cmd := range []string{"HGET k field", "KEYS *", "DBSIZE", "LLEN k"} {
		writes := runRedisReadLeaseCommand(t, s, t.Context(), cmd)
		require.Len(t, writes, 1)
		require.Equal(t, "error", writes[0].op)
		require.Empty(t, coord.events)
	}
}

type redisReadLeaseBenchmarkCoordinator struct{ stubAdapterCoordinator }

func (*redisReadLeaseBenchmarkCoordinator) EngineGroupIDForKey(key []byte) uint64 {
	return 1 + uint64(key[len(key)-1]%2)
}

func BenchmarkRedisReadLease(b *testing.B) {
	r := &RedisServer{coordinator: &redisReadLeaseBenchmarkCoordinator{}}
	for name, keys := range map[string][][]byte{"single": {[]byte("item")}, "two-groups": {[]byte("a"), []byte("b"), []byte("c"), []byte("d")}} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := r.leaseRedisKeys(b.Context(), keys); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRedisReadLeaseLegacyCardinalityOnce(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	set, err := marshalSetValue(redisSetValue{Members: []string{"a", "b"}})
	require.NoError(t, err)
	sorted, err := marshalZSetValue(redisZSetValue{Entries: []redisZSetEntry{{Member: "a", Score: 1}, {Member: "b", Score: 2}}})
	require.NoError(t, err)
	require.NoError(t, s.store.PutAt(t.Context(), redisSetKey([]byte("first")), set, 1, 0))
	require.NoError(t, s.store.PutAt(t.Context(), redisZSetKey([]byte("second")), sorted, 2, 0))
	for _, command := range []string{"SCARD first", "ZCARD second"} {
		coord.events = nil
		coord.deadlines = nil
		writes := runRedisReadLeaseCommand(t, s, t.Context(), command)
		require.Equal(t, []commandRecorderEntry{{op: "int", i: 2}}, writes)
		require.Len(t, coord.deadlines, 1)
		require.Equal(t, string(redisUserRouteKey([]byte(strings.Fields(command)[1]))), coord.events[0])
	}
}

func TestRedisReadLeaseIndexedScan(t *testing.T) {
	t.Parallel()
	s, st, engine := newRedisKeyIndexTestServer(t)
	ctx := t.Context()
	require.NoError(t, st.PutAt(ctx, redisStrKey([]byte("k")), []byte("v"), 1, 0))
	view, ok := s.redisIndexView()
	require.True(t, ok)
	require.NoError(t, s.buildRedisKeyIndex(ctx, view))
	require.True(t, s.canStartIndexedScan(0, []byte("*")))
	coord := &redisReadLeaseProbe{}
	s.coordinator = coord
	coord.fail = func(context.Context, string) error { return errors.New("scan lease refused") }
	engine.readFence = func(context.Context) error { t.Error("indexed snapshot before lease"); return nil }
	writes := runRedisReadLeaseCommand(t, s, ctx, "SCAN 0")
	require.Len(t, writes, 1)
	require.Equal(t, "error", writes[0].op)
	require.Contains(t, writes[0].s, "scan lease refused")
	require.Equal(t, []string{"all"}, coord.events)
}

func TestRedisReadLeaseXReadPollExpiry(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	coord.fail = func(ctx context.Context, _ string) error {
		if len(coord.events) == 1 {
			<-ctx.Done()
			return status.Error(codes.DeadlineExceeded, "BLOCK expired")
		}
		return nil
	}
	writes := runRedisReadLeaseCommand(t, s, t.Context(), "XREAD BLOCK 20 STREAMS k 0-0")
	require.Equal(t, []commandRecorderEntry{{op: "array", n: -1}}, writes)
	require.Len(t, coord.deadlines, 2, "final type check must use a fresh deadline")
}

func TestRedisReadLeaseCanceledKeyspaceAndEmptyLuaRead(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, s.leaseRedisKeyspace(ctx), context.Canceled)
	require.ErrorIs(t, s.leaseLuaCompatRead(t.Context(), cmdLLen, nil), kv.ErrInvalidRequest)
	require.NoError(t, s.leaseLuaCompatRead(t.Context(), cmdRename, [][]byte{[]byte("old"), []byte("new")}))
	require.Empty(t, coord.events)
}
