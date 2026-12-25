package adapter

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestRedisResultEnvelopes(t *testing.T) {
	results := []redisResult{
		{typ: resultNil}, {typ: resultString, str: "OK"}, {typ: resultBulk, bulk: []byte("a\x00b")},
		{typ: resultInt, integer: -1}, {typ: resultArray, arr: []string{"x", "y"}}, {typ: resultError, err: errors.New("ERR bad input")},
	}
	want := []commandRecorderEntry{{op: "null"}, {op: "string", s: "OK"}, {op: "bulk", s: "a\x00b"}, {op: "int", i: -1}, {op: "array", n: 2}, {op: "bulk", s: "x"}, {op: "bulk", s: "y"}, {op: "error", s: "ERR bad input"}}
	standalone := &commandRecorder{}
	for _, res := range results {
		writeRedisStandaloneResult(standalone, []redisResult{res})
	}
	require.Equal(t, want, standalone.writes)
	exec := &commandRecorder{}
	new(RedisServer).writeResults(exec, results)
	require.Equal(t, append([]commandRecorderEntry{{op: "array", n: len(results)}}, want...), exec.writes)
	for _, bad := range [][]redisResult{nil, results} {
		c := &commandRecorder{}
		writeRedisStandaloneResult(c, bad)
		require.Equal(t, []commandRecorderEntry{{op: "null"}}, c.writes)
	}
}

type listPushHook struct{ run redis.ProcessHook }

func (h listPushHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h listPushHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h listPushHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook { return h.run }

func TestRedisProxyPushArgumentsAndCancellation(t *testing.T) {
	for _, name := range []string{"lpush", "rpush"} {
		t.Run(name, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			client.AddHook(listPushHook{run: func(ctx context.Context, cmd redis.Cmder) error {
				require.Equal(t, []any{name, "key", "a\x00b", "c"}, cmd.Args())
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), redisDispatchTimeout)
				require.NoError(t, ctx.Err())
				cancel()
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				return ctx.Err()
			}})
			r := &RedisServer{coordinator: &stubAdapterCoordinator{raftLeader: "leader"}, leaderRedis: map[string]string{"leader": "redis"}, leaderClients: map[string]*redis.Client{"redis": client}}
			push := r.proxyLPush
			if name == "rpush" {
				push = r.proxyRPush
			}
			_, err := push([]byte("key"), [][]byte{[]byte("a\x00b"), []byte("c")}, parent)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
