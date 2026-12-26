package adapter

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type redisFollowerRawProbe struct {
	pb.UnimplementedRawKVServer
	get func(context.Context, string) (*pb.RawGetResponse, error)
}

func (p *redisFollowerRawProbe) RawGet(ctx context.Context, req *pb.RawGetRequest) (*pb.RawGetResponse, error) {
	return p.get(ctx, string(req.GetKey()))
}

// The follower knows the Raft leader but has no Redis address for it.
func newRedisRawFollower(t *testing.T, probe *redisFollowerRawProbe) *RedisServer {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterRawKVServer(server, probe)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	s, coord := newRedisReadLeaseServer(t)
	coord.leaderSet, coord.leader, coord.raftLeader = true, false, "passthrough:///leader"
	require.NoError(t, s.relayConnCache.SetDialOptions(func(string) ([]grpc.DialOption, error) {
		return []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				conn, err := listener.DialContext(ctx)
				return conn, errors.WithStack(err)
			}),
		}, nil
	}))
	return s
}

func TestRedisReadLeaseFollowerRawLastKeyDeadline(t *testing.T) {
	t.Parallel()
	reached := make(chan struct{}, 1)
	s := newRedisRawFollower(t, &redisFollowerRawProbe{get: func(ctx context.Context, key string) (*pb.RawGetResponse, error) {
		switch key {
		case "first":
			return &pb.RawGetResponse{Exists: true}, nil
		case string(listMetaKey([]byte("last"))):
			reached <- struct{}{}
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, "request expired during list lookup")
		default:
			return &pb.RawGetResponse{}, nil
		}
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	writes := runRedisReadLeaseCommand(t, s, ctx, "EXISTS first last")
	require.Len(t, reached, 1, "the last raw probe must use the shared deadline")
	require.Len(t, writes, 1)
	require.Equal(t, "error", writes[0].op, "must not return a partial count")
	require.Equal(t, redisOutcomeUnknownReply, writes[0].s)
}

func TestRedisReadLeaseFollowerRawFailures(t *testing.T) {
	t.Parallel()
	key := []byte("k")
	for _, failed := range [][]byte{redisStrKey(key), redisTTLKey(key), key, redisHashKey(key), store.StreamMetaKey(key), redisHLLKey(key), listMetaKey(key)} {
		t.Run(string(failed), func(t *testing.T) {
			s := newRedisRawFollower(t, &redisFollowerRawProbe{get: func(_ context.Context, k string) (*pb.RawGetResponse, error) {
				if k == string(key) && string(failed) == string(redisTTLKey(key)) {
					return &pb.RawGetResponse{Exists: true}, nil
				}
				if k == string(failed) {
					return nil, status.Error(codes.Unavailable, "raw read failed")
				}
				return &pb.RawGetResponse{}, nil
			}})
			writes := runRedisReadLeaseCommand(t, s, t.Context(), "EXISTS k")
			require.Len(t, writes, 1)
			require.Equal(t, "error", writes[0].op)
			require.Equal(t, redisOutcomeUnknownReply, writes[0].s)
			_, err := s.leaderLogicalExists(t.Context(), key)
			require.Equal(t, codes.Unavailable, status.Code(err))
		})
	}
}

func TestRedisReadLeaseFollowerRawResults(t *testing.T) {
	t.Parallel()
	expired := time.Now().Add(-time.Hour)
	data := map[string][]byte{
		string(redisStrKey([]byte("live"))):  encodeRedisStr(nil, nil),
		string(redisStrKey([]byte("gone"))):  encodeRedisStr(nil, &expired),
		"old":                                []byte("bare"),
		string(redisHashKey([]byte("hash"))): []byte("hash"),
		string(redisTTLKey([]byte("past"))):  encodeRedisTTL(expired),
		"past":                               []byte("expired"),
	}
	s := newRedisRawFollower(t, &redisFollowerRawProbe{get: func(_ context.Context, key string) (*pb.RawGetResponse, error) {
		value, ok := data[key]
		return &pb.RawGetResponse{Exists: ok, Value: value}, nil
	}})
	for _, tc := range []struct {
		keys string
		want int64
	}{
		{"absent past gone", 0},
		{"old hash", 2},
		{"live live", 2},
		{string(redisHashKey([]byte("hash"))), 0},
	} {
		writes := runRedisReadLeaseCommand(t, s, t.Context(), "EXISTS "+tc.keys)
		require.Equal(t, []commandRecorderEntry{{op: "int", i: tc.want}}, writes, tc.keys)
	}
}

func TestRedisReadLeaseXReadFinalLeaseDeadline(t *testing.T) {
	t.Parallel()
	s, coord := newRedisReadLeaseServer(t)
	first := string(redisUserRouteKey([]byte("first")))
	second := string(redisUserRouteKey([]byte("second")))
	coord.fail = func(ctx context.Context, name string) error {
		if name == second {
			<-ctx.Done()
			return status.Error(codes.DeadlineExceeded, "final owner lease expired")
		}
		return nil
	}
	reply := new(commandRecorder)
	s.writeXReadFinalOrNull(reply, xreadRequest{keys: [][]byte{[]byte("first"), []byte("second")}})
	require.Equal(t, []string{first, second}, coord.events)
	require.Len(t, reply.writes, 1)
	require.Equal(t, "error", reply.writes[0].op)
	require.Equal(t, redisOutcomeUnknownReply, reply.writes[0].s)
}

func TestRedisReadLeaseFollowerRawInlineExpiry(t *testing.T) {
	t.Parallel()
	key := []byte("k")
	expired := time.Now().Add(-time.Hour)
	deadline := redisExpireAtMillis(expired)
	expiredHLL, err := encodeRedisHLL(redisSetValue{Members: []string{"v"}}, &expired)
	require.NoError(t, err)
	liveHLL, err := encodeRedisHLL(redisSetValue{Members: []string{"v"}}, nil)
	require.NoError(t, err)
	expiredList, err := store.MarshalListMeta(store.ListMeta{Tail: 1, Len: 1, ExpireAt: deadline})
	require.NoError(t, err)
	liveList, err := store.MarshalListMeta(store.ListMeta{Tail: 1, Len: 1})
	require.NoError(t, err)
	expiredStream, err := store.MarshalStreamMeta(store.StreamMeta{Length: 1, LastMs: 1, ExpireAt: deadline})
	require.NoError(t, err)
	liveStream, err := store.MarshalStreamMeta(store.StreamMeta{Length: 1, LastMs: 1})
	require.NoError(t, err)

	for _, tc := range []struct {
		name            string
		physical, value []byte
		staleIndex      bool
		want            int64
	}{
		{"current stream", store.StreamMetaKey(key), liveStream, false, 1},
		{"expired stream", store.StreamMetaKey(key), expiredStream, false, 0},
		{"expired hll", redisHLLKey(key), expiredHLL, false, 0},
		{"expired list", listMetaKey(key), expiredList, false, 0},
		{"stream overrides legacy", store.StreamMetaKey(key), liveStream, true, 1},
		{"hll overrides legacy", redisHLLKey(key), liveHLL, true, 1},
		{"list overrides legacy", listMetaKey(key), liveList, true, 1},
		{"legacy stream respects index", store.StreamMetaKey(key), liveStream[:redisWideMetaLegacySizeBytes], true, 0},
		{"legacy list respects index", listMetaKey(key), liveList[:redisWideMetaLegacySizeBytes], true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newRedisRawFollower(t, &redisFollowerRawProbe{get: func(_ context.Context, physical string) (*pb.RawGetResponse, error) {
				if physical == string(tc.physical) {
					return &pb.RawGetResponse{Exists: true, Value: tc.value}, nil
				}
				if tc.staleIndex && physical == string(redisTTLKey(key)) {
					return &pb.RawGetResponse{Exists: true, Value: encodeRedisTTL(expired)}, nil
				}
				return &pb.RawGetResponse{}, nil
			}})
			writes := runRedisReadLeaseCommand(t, s, t.Context(), "EXISTS k")
			require.Equal(t, []commandRecorderEntry{{op: "int", i: tc.want}}, writes)
		})
	}
}
