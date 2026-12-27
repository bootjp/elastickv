package adapter

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv/kvtest"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
)

func combinedCommand(t *testing.T, local *RedisServer, args [][]byte) string {
	t.Helper()
	conn := &computeParityConn{}
	cmd := redcon.Command{Args: args}
	name := strings.ToUpper(string(args[0]))
	if err := validateRedisArity(cmd); err != nil {
		conn.WriteError(err.Error())
	} else {
		local.dispatchCommand(conn, name, local.route[name], cmd, time.Now())
	}
	return conn.raw.String()
}

func newCombinedParityServer(t *testing.T) *RedisServer {
	t.Helper()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	coord := newLocalAdapterCoordinatorWithOptions(st, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, DelPrefix: kvtest.PrefixApply, ValidateReadKeys: true})
	local := NewRedisServer(nil, "", st, coord, nil, nil, WithRedisRequestAdmission(func(ctx context.Context) (RequestOwnership, error) {
		return &testRequestOwnership{ctx: ctx}, nil
	}))
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	return local
}

func commandArgs(parts ...string) [][]byte {
	args := make([][]byte, len(parts))
	for i, s := range parts {
		args[i] = []byte(s)
	}
	return args
}

func TestRedisComputeWriteParity(t *testing.T) {
	t.Parallel()
	local := newCombinedParityServer(t)
	remote := writeFixture(t)
	client := RedisComputeClient{Read: remote.reader, Write: remote.writer}
	const key = "cache:\x00\xff"
	const null = "$-1\r\n"
	const ok = "+OK\r\n"
	const badNumber = "-ERR value is not an integer or out of range\r\n"
	for i, tc := range []struct {
		parts []string
		want  string
	}{
		{[]string{"GET", key}, null},
		{[]string{"SET", key, "A", "XX"}, null},
		{[]string{"sEtNx", key, ""}, ":1\r\n"},
		{[]string{"INCR", key}, badNumber},
		{[]string{"setnx", key, "ignored"}, ":0\r\n"},
		{[]string{"GET", key}, "$0\r\n\r\n"},
		{[]string{"SET", key, "a\x00\r\n", "GET"}, "$0\r\n\r\n"},
		{[]string{"SET", key, "new", "NX", "GET"}, null},
		{[]string{"gEtDeL", key}, "$4\r\na\x00\r\n\r\n"},
		{[]string{"GETDEL", key}, null},
		{[]string{"INCR", key}, ":1\r\n"},
		{[]string{"incr", key}, ":2\r\n"},
		{[]string{"SET", key, "9223372036854775807", "xx", "get"}, "$1\r\n2\r\n"},
		{[]string{"INCR", key}, "-ERR increment or decrement would overflow\r\n"},
		{[]string{"SET", key, "text"}, ok},
		{[]string{"INCR", key}, badNumber},
		{[]string{"DEL", key}, ":1\r\n"},
		{[]string{"DEL", key}, ":0\r\n"},
		{[]string{"SETEX", key, "300", "7"}, ok},
		{[]string{"INCR", key}, ":8\r\n"},
		{[]string{"GETDEL", key}, "$1\r\n8\r\n"},
		{[]string{"SET", key, "6", "NX", "PX", "30000"}, ok},
		{[]string{"SET", key, "7", "xx", "get", "EX", "15"}, "$1\r\n6\r\n"},
		{[]string{"GET", key}, "$1\r\n7\r\n"},
		{[]string{"SET", key, "v", "nx", "xx"}, "-ERR syntax error\r\n"},
		{[]string{"SET", key, "v", "PX", "no"}, badNumber},
		{[]string{"SET", key, "v", "EX", "0"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SETEX", key, "bad", "v"}, "-ERR invalid expire time in 'setex' command\r\n"},
		{[]string{"SET", key}, "-ERR wrong number of arguments for 'SET' command\r\n"},
		{[]string{"GET", key}, "$1\r\n7\r\n"},
	} {
		args := commandArgs(tc.parts...)
		combined := combinedCommand(t, local, args)
		require.Equal(t, tc.want, combined, "combined step %d: %q", i, tc.parts)
		remote.now.Store(time.Now().UnixMilli())
		reply, closeSession := client.Command(t.Context(), args)
		require.False(t, closeSession, "step %d", i)
		require.Equal(t, combined, string(reply), "step %d: %q", i, tc.parts)
	}
}

func TestRedisComputeWriteLegacyParity(t *testing.T) {
	t.Parallel()
	key := []byte("cache:legacy")
	past, future := time.UnixMilli(1), time.Now().Add(time.Hour)
	live, err := encodeRedisHLL(redisSetValue{}, nil)
	require.NoError(t, err)
	expired, err := encodeRedisHLL(redisSetValue{}, &past)
	require.NoError(t, err)
	hash := store.HashFieldKey(key, []byte("field"))
	for _, tc := range []struct {
		name          string
		record, value []byte
		index         *time.Time
		sequence      [][]string
	}{
		{"bare with TTL", key, []byte("41"), &future, [][]string{{"INCR"}, {"GETDEL"}, {"GET"}}},
		{"old header", redisStrKey(key), []byte("41"), &future, [][]string{{"INCR"}, {"GETDEL"}}},
		{"expired bare", key, []byte("41"), &past, [][]string{{"DEL"}, {"SET", "1", "NX"}, {"GETDEL"}, {"GET"}}},
		{"inline over stale index", redisStrKey(key), encodeRedisStr([]byte("7"), nil), &past, [][]string{{"INCR"}, {"SET", "2", "GET"}, {"DEL"}}},
		{"HLL", redisHLLKey(key), live, nil, [][]string{{"SETNX", "1"}, {"INCR"}, {"GETDEL"}, {"SET", "2", "GET"}, {"GET"}}},
		{"expired HLL", redisHLLKey(key), expired, &future, [][]string{{"SET", "1", "NX"}, {"GETDEL"}}},
		{"collection", hash, []byte("v"), nil, [][]string{{"INCR"}, {"GETDEL"}, {"SET", "x", "NX", "GET"}, {"SET", "x", "GET"}, {"SET", "1", "XX"}, {"GETDEL"}, {"GET"}}},
		{"expired collection", hash, []byte("v"), &past, [][]string{{"SETNX", "1"}, {"DEL"}, {"GET"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, remote := newCombinedParityServer(t), writeFixture(t)
			client := RedisComputeClient{Read: remote.reader, Write: remote.writer}
			for _, st := range []store.MVCCStore{local.store, remote.store} {
				require.NoError(t, st.PutAt(t.Context(), tc.record, tc.value, 1, 0))
				if tc.index != nil {
					require.NoError(t, st.PutAt(t.Context(), redisTTLKey(key), encodeRedisTTL(*tc.index), 2, 0))
				}
			}
			for _, parts := range tc.sequence {
				args := commandArgs(append([]string{parts[0], string(key)}, parts[1:]...)...)
				expected := combinedCommand(t, local, args)
				require.NotEmpty(t, expected)
				remote.now.Store(time.Now().UnixMilli())
				got, closeSession := client.Command(t.Context(), args)
				require.False(t, closeSession)
				require.Equal(t, expected, string(got), "command %q", parts)
			}
		})
	}
}

func TestRedisComputeWriteExpiry(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	client := RedisComputeClient{Read: f.reader, Write: f.writer}
	const key = "cache:expiry"
	command := func(want string, args ...string) {
		t.Helper()
		reply, closeSession := client.Command(t.Context(), commandArgs(args...))
		require.False(t, closeSession)
		require.Equal(t, want, string(reply))
	}
	command("+OK\r\n", "SETEX", key, "2", "5")
	f.now.Store(1500)
	command(":6\r\n", "INCR", key)
	date := time.UnixMilli(3000)
	for k, want := range map[string][]byte{
		string(redisStrKey([]byte(key))): encodeRedisStr([]byte("6"), &date),
		string(redisTTLKey([]byte(key))): encodeRedisTTL(date),
	} {
		v, err := f.store.GetAt(t.Context(), []byte(k), f.store.LastCommitTS())
		require.NoError(t, err)
		require.Equal(t, want, v)
	}
	const refused = "-ERR conditional write cannot extend or remove an active expiry\r\n"
	command(refused, "SET", key, "x", "XX")
	command(refused, "SET", key, "x", "GET", "PX", "1501")
	command("$-1\r\n", "SET", key, "x", "NX", "GET")
	command("$1\r\n6\r\n", "GET", key)
	require.EqualValues(t, 2, f.dispatches.Load())
	command("$1\r\n6\r\n", "SET", key, "1", "XX", "GET", "PX", "1500")
	f.now.Store(3000)
	command("$-1\r\n", "GET", key)
	command(":1\r\n", "SETNX", key, "9")
	command("$1\r\n9\r\n", "GETDEL", key)
}

func TestRedisComputeRejectsUnsupportedWrites(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	c := RedisComputeClient{Read: f.reader, Write: f.writer}
	for _, parts := range [][]string{
		{"INCR", "bad:key"}, {"DEL", "cache:a", "cache:b"}, {"SET", "cache:a", "v", "KEEPTTL"},
		{"INCR", "cache:a", "cache:b"}, {"MSET", "cache:a", "v"}, {"SETEX", "cache:k", "2", strings.Repeat("v", ComputeMaxValueBytes+1)},
		{"SET", strings.Repeat("x", ComputeMaxKeyBytes+1), "value"}, {"MULTI"},
	} {
		reply, closeSession := c.Command(t.Context(), commandArgs(parts...))
		require.False(t, closeSession)
		require.True(t, strings.HasPrefix(string(reply), "-ERR ") || strings.HasPrefix(string(reply), "-NOPERM "), string(reply))
	}
	require.Zero(t, f.dispatches.Load())
}

func TestRedisComputeOptionBudget(t *testing.T) {
	t.Parallel()
	f := writeFixture(t)
	client := RedisComputeClient{Read: f.reader, Write: f.writer}
	for _, tc := range []struct {
		name  string
		parts func(string) [][]byte
	}{
		{"set", func(n string) [][]byte { return commandArgs("SET", "cache:k", "v", "EX", n) }},
		{"setex", func(n string) [][]byte { return commandArgs("SETEX", "cache:k", n, "v") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := f.dispatches.Load()
			// Both command forms have five bytes outside the key, value and number.
			seconds := strings.Repeat("0", 122) + "1"
			out, closeSession := client.Command(t.Context(), tc.parts(seconds))
			require.False(t, closeSession)
			require.Equal(t, "+OK\r\n", string(out))
			out, closeSession = client.Command(t.Context(), tc.parts("0"+seconds))
			require.False(t, closeSession)
			require.Equal(t, "-ERR command and options too long\r\n", string(out))
			require.Equal(t, before+1, f.dispatches.Load())
		})
	}
}
