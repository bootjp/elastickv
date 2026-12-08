package adapter

import (
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv/kvtest"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
)

// helloReplyElement is a captured reply element in the order it was
// written to the redcon.Conn by a HELLO handler. RESP2 encodes the
// HELLO reply as a flat array of alternating bulk-string keys and
// per-type values; preserving the original type (bulk-string / int /
// array-header) is the only way to distinguish `proto` (integer 2)
// from `version` (bulk "7.0.0") or `modules` (empty array header).
type helloReplyElement struct {
	kind string // "bulk" | "string" | "int" | "arrayHeader" | "null"
	str  string
	num  int64
}

// helloRecordingConn is a redcon.Conn stub specifically for HELLO
// tests. Unlike the generic recordingConn in redis_retry_test.go it
// preserves the FULL ordered write sequence so we can assert the
// HELLO reply shape (alternating keys/values with mixed types). It
// also implements SetContext / Context so the per-connection state
// (client name, conn ID) used by HELLO and CLIENT survives across
// calls in a single test.
type helloRecordingConn struct {
	writes []helloReplyElement
	err    string
	str    string
	ctx    any
}

func (c *helloRecordingConn) RemoteAddr() string    { return "127.0.0.1:0" }
func (c *helloRecordingConn) Close() error          { return nil }
func (c *helloRecordingConn) WriteError(msg string) { c.err = msg }
func (c *helloRecordingConn) WriteString(s string) {
	c.str = s
	// Recorded as a distinct "string" kind so a future regression that
	// swaps WriteBulkString for WriteString (or vice versa) fails the
	// wire-shape assertions instead of passing silently.
	c.writes = append(c.writes, helloReplyElement{kind: "string", str: s})
}
func (c *helloRecordingConn) WriteBulk(bulk []byte) {
	c.writes = append(c.writes, helloReplyElement{kind: "bulk", str: string(bulk)})
}
func (c *helloRecordingConn) WriteBulkFrom(n int64, reader io.Reader) {
	c.WriteBulk(readTestBulk(n, reader))
}

func (c *helloRecordingConn) WriteBulkString(bulk string) {
	c.writes = append(c.writes, helloReplyElement{kind: "bulk", str: bulk})
}
func (c *helloRecordingConn) WriteInt(num int) {
	c.writes = append(c.writes, helloReplyElement{kind: "int", num: int64(num)})
}
func (c *helloRecordingConn) WriteInt64(num int64) {
	c.writes = append(c.writes, helloReplyElement{kind: "int", num: num})
}
func (c *helloRecordingConn) WriteUint64(num uint64) {
	if num > math.MaxInt64 {
		c.writes = append(c.writes, helloReplyElement{kind: "int", num: math.MaxInt64})
		return
	}
	c.writes = append(c.writes, helloReplyElement{kind: "int", num: int64(num)})
}
func (c *helloRecordingConn) WriteArray(count int) {
	c.writes = append(c.writes, helloReplyElement{kind: "arrayHeader", num: int64(count)})
}
func (c *helloRecordingConn) WriteNull() {
	c.writes = append(c.writes, helloReplyElement{kind: "null"})
}
func (c *helloRecordingConn) WriteRaw(data []byte)           {}
func (c *helloRecordingConn) WriteAny(v any)                 {}
func (c *helloRecordingConn) Context() any                   { return c.ctx }
func (c *helloRecordingConn) SetContext(v any)               { c.ctx = v }
func (c *helloRecordingConn) SetReadBuffer(bytes int)        {}
func (c *helloRecordingConn) Detach() redcon.DetachedConn    { return nil }
func (c *helloRecordingConn) ReadPipeline() []redcon.Command { return nil }
func (c *helloRecordingConn) PeekPipeline() []redcon.Command { return nil }
func (c *helloRecordingConn) NetConn() net.Conn              { return nil }

func newHelloTestServer(t *testing.T, leader bool) *RedisServer {
	t.Helper()
	return &RedisServer{
		coordinator: &stubAdapterCoordinator{leaderSet: true, leader: leader},
	}
}

// decodeHelloReply walks the flat RESP2 alternating key/value sequence
// the HELLO handler writes and returns a map keyed by the HELLO field
// names, plus separate accessors for non-string values so tests don't
// have to re-parse type-variant fields (`proto` is int, `modules` is
// an array header).
type decodedHello struct {
	serverName string
	version    string
	proto      int64
	id         int64
	mode       string
	role       string
	modulesLen int64
}

func decodeHello(t *testing.T, writes []helloReplyElement) decodedHello {
	t.Helper()
	require.GreaterOrEqual(t, len(writes), 1, "HELLO must emit at least an array header")
	require.Equal(t, "arrayHeader", writes[0].kind, "HELLO must start with an array header")
	require.Equal(t, int64(14), writes[0].num, "HELLO reply must be a 14-element flat array")

	body := writes[1:]
	require.Equal(t, 14, len(body), "HELLO body must be 14 elements after the header")

	// Pair up alternating key/value slots. Keys are always bulk strings.
	var out decodedHello
	for i := 0; i < len(body); i += 2 {
		key := body[i]
		val := body[i+1]
		require.Equal(t, "bulk", key.kind, "HELLO key at index %d must be bulk string", i)
		switch key.str {
		case "server":
			require.Equal(t, "bulk", val.kind)
			out.serverName = val.str
		case "version":
			require.Equal(t, "bulk", val.kind)
			out.version = val.str
		case "proto":
			require.Equal(t, "int", val.kind)
			out.proto = val.num
		case "id":
			require.Equal(t, "int", val.kind)
			out.id = val.num
		case "mode":
			require.Equal(t, "bulk", val.kind)
			out.mode = val.str
		case "role":
			require.Equal(t, "bulk", val.kind)
			out.role = val.str
		case "modules":
			require.Equal(t, "arrayHeader", val.kind)
			out.modulesLen = val.num
		default:
			t.Fatalf("unexpected HELLO key %q", key.str)
		}
	}
	return out
}

func TestHello_NoArgs_ReturnsExpectedMap(t *testing.T) {
	t.Parallel()

	r := &RedisServer{coordinator: &kvtest.NopCoordinator{}}
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})

	require.Empty(t, conn.err, "HELLO with no args must succeed")
	out := decodeHello(t, conn.writes)
	require.Equal(t, "redis", out.serverName)
	require.Equal(t, helloReplyVersion, out.version)
	require.Equal(t, int64(2), out.proto)
	require.Equal(t, "standalone", out.mode)
	require.Equal(t, "master", out.role)
	require.Equal(t, int64(0), out.modulesLen)
	require.Greater(t, out.id, int64(0), "HELLO must assign a connection id >= 1")
}

func TestHello_Proto2_ReturnsExpectedMap(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello), []byte("2")}})

	require.Empty(t, conn.err)
	out := decodeHello(t, conn.writes)
	require.Equal(t, int64(2), out.proto)
}

func TestHello_Proto3_RejectsWithNOPROTO(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello), []byte("3")}})

	require.Contains(t, conn.err, "NOPROTO",
		"HELLO 3 must be rejected with NOPROTO so clients fall back to RESP2")
	require.Empty(t, conn.writes, "no reply body should be emitted on NOPROTO")
}

func TestHello_InvalidProtocolVersion(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	for _, version := range []string{"foo", "02", "+2", "9223372036854775808"} {
		t.Run(version, func(t *testing.T) {
			conn := &helloRecordingConn{}
			r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello), []byte(version)}})
			require.Equal(t, "ERR Protocol version is not an integer or out of range", conn.err)
			require.Empty(t, conn.writes)
		})
	}
}

func TestHello_Auth_RejectsWithNOPERM(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdHello), []byte("2"), []byte("AUTH"), []byte("user"), []byte("pass"),
	}})

	require.Contains(t, conn.err, "NOPERM",
		"HELLO AUTH must be rejected because elastickv has no auth layer")
}

func TestHello_SetName_PersistsInConnStateAndCLIENT_GETNAME(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdHello), []byte("2"), []byte("SETNAME"), []byte("myclient"),
	}})

	require.Empty(t, conn.err, "HELLO SETNAME must succeed")
	_ = decodeHello(t, conn.writes)

	// The subsequent CLIENT GETNAME must return the name we just set,
	// which proves HELLO SETNAME wrote into the same slot CLIENT reads
	// from instead of silently dropping the name on the floor.
	getConn := &helloRecordingConn{ctx: conn.ctx}
	r.client(getConn, redcon.Command{Args: [][]byte{[]byte(cmdClient), []byte("GETNAME")}})
	require.Empty(t, getConn.err)
	require.Len(t, getConn.writes, 1)
	require.Equal(t, "bulk", getConn.writes[0].kind)
	require.Equal(t, "myclient", getConn.writes[0].str)
}

func TestHello_Role_ReflectsCoordinatorIsLeader(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		isLeader bool
		want     string
	}{
		{"leader reports master", true, "master"},
		{"follower reports slave", false, "slave"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newHelloTestServer(t, tc.isLeader)
			conn := &helloRecordingConn{}
			r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})
			require.Empty(t, conn.err)
			out := decodeHello(t, conn.writes)
			require.Equal(t, tc.want, out.role)
		})
	}
}

func TestHello_SyntaxErrorOnDanglingSetName(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	// SETNAME with no value: must surface a syntax error, not panic
	// on args[i+1] indexing.
	r.hello(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdHello), []byte("2"), []byte("SETNAME"),
	}})
	require.Equal(t, "ERR Syntax error in HELLO option 'SETNAME'", conn.err)
}

func TestHelloRESP2WireHandshake(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"legacy", "protected"} {
		t.Run(mode, func(t *testing.T) {
			st := newRedisWireStore(t)
			var options []RedisServerOption
			if mode == "legacy" {
				options = append(options, WithRedisRequestAdmission(nil))
			}
			server := startRedisWireServer(t, st, &kvtest.NopCoordinator{}, newRedisWireTestGate(t), options...)
			conn := dialRedisWire(t, server)
			helloReply := fmt.Sprintf("*14\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$%d\r\n%s\r\n"+
				"$5\r\nproto\r\n:2\r\n$2\r\nid\r\n:1\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n"+
				"$4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n", len(helloReplyVersion), helloReplyVersion)

			conn.send(t, []string{"HELLO", "3", "SETNAME", "ignored"},
				[]string{"CLIENT", "GETNAME"},
				[]string{"HeLLo", "2", "sEtNaMe", "worker"},
				[]string{"CLIENT", "ID"},
				[]string{"HELLO", "2", "SETNAME", "temp", "SETNAME", "bad name"},
				[]string{"CLIENT", "SETNAME", "bad name"},
				[]string{"CLIENT", "GETNAME"},
				[]string{"HELLO", "2", "SETNAME", ""},
				[]string{"CLIENT", "GETNAME"},
				[]string{"HELLO"})
			conn.want(t, "-NOPROTO unsupported protocol version\r\n$-1\r\n")
			conn.want(t, helloReply+":1\r\n")
			conn.want(t, "-"+invalidClientNameReply+"\r\n-"+invalidClientNameReply+"\r\n$6\r\nworker\r\n")
			conn.want(t, helloReply+"$-1\r\n"+helloReply)
		})
	}
}

func TestHello_SetNameNotPersistedOnLaterAuthError(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}
	state := getConnState(conn)
	state.clientName = "prev"

	// SETNAME parses OK but then AUTH fails -- the clientName must
	// NOT have been committed, so GETNAME should still return "prev".
	r.hello(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdHello), []byte("2"),
		[]byte("SETNAME"), []byte("newname"),
		[]byte("AUTH"), []byte("u"), []byte("p"),
	}})
	require.Contains(t, conn.err, "NOPERM")
	require.Equal(t, "prev", state.clientName,
		"HELLO must be all-or-nothing: SETNAME side effect must not persist on later error")
}

func TestHello_SetNameNotPersistedOnLaterUnknownOption(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}
	state := getConnState(conn)
	state.clientName = "prev"

	// SETNAME parses OK but a later unknown option aborts parsing.
	// clientName must remain "prev".
	r.hello(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdHello), []byte("2"),
		[]byte("SETNAME"), []byte("newname"),
		[]byte("BOGUS"),
	}})
	require.NotEmpty(t, conn.err)
	require.Equal(t, "prev", state.clientName)
}

func TestHello_ConnIDIsStableWithinConnection(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})
	first := decodeHello(t, conn.writes).id

	// Reset just the captured writes; keep the stored connState so
	// the second HELLO must see the same already-assigned id rather
	// than allocating a fresh one.
	conn.writes = nil
	r.hello(conn, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})
	second := decodeHello(t, conn.writes).id

	require.Equal(t, first, second,
		"HELLO called twice on the same connection must return the same id")
}

func TestHello_ConnIDsAreDistinctAcrossConnections(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	connA := &helloRecordingConn{}
	connB := &helloRecordingConn{}

	r.hello(connA, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})
	r.hello(connB, redcon.Command{Args: [][]byte{[]byte(cmdHello)}})

	idA := decodeHello(t, connA.writes).id
	idB := decodeHello(t, connB.writes).id
	require.NotEqual(t, idA, idB, "distinct connections must get distinct HELLO ids")
}

// TestHello_MetricsRecordsKnownCommand verifies that a HELLO request
// dispatched through the metrics wrapper records against the "HELLO"
// label, not the "unknown" bucket. Before this change the adapter
// rejected HELLO as an unsupported command, which meant every go-redis
// / ioredis connection-setup HELLO inflated the unsupported-command
// metric — exactly the motivation for implementing the command.
func TestHello_MetricsRecordsKnownCommand(t *testing.T) {
	t.Parallel()

	registry := monitoring.NewRegistry("n1", "10.0.0.1:50051")
	r := &RedisServer{
		coordinator:     &stubAdapterCoordinator{leaderSet: true, leader: true},
		requestObserver: registry.RedisObserver(),
	}

	conn := &helloRecordingConn{}
	handler := r.hello
	cmd := redcon.Command{Args: [][]byte{[]byte(cmdHello)}}
	r.dispatchCommand(conn, cmdHello, handler, cmd, time.Now())

	err := testutil.GatherAndCompare(
		registry.Gatherer(),
		strings.NewReader(`
# HELP elastickv_redis_requests_total Total number of Redis API requests by command and outcome.
# TYPE elastickv_redis_requests_total counter
elastickv_redis_requests_total{command="HELLO",node_address="10.0.0.1:50051",node_id="n1",outcome="success"} 1
`),
		"elastickv_redis_requests_total",
	)
	require.NoError(t, err)
}

func TestClient_SetName_RejectsWrongArity(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}
	state := getConnState(conn)
	state.clientName = "prev"

	// CLIENT SETNAME with no value (2 args total).
	r.client(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETNAME"),
	}})
	require.Contains(t, conn.err, "wrong number of arguments")
	require.Equal(t, "prev", state.clientName, "malformed SETNAME must not clobber clientName")

	// CLIENT SETNAME foo bar (4 args total) — also rejected.
	conn2 := &helloRecordingConn{}
	state2 := getConnState(conn2)
	state2.clientName = "prev"
	r.client(conn2, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETNAME"), []byte("foo"), []byte("bar"),
	}})
	require.Contains(t, conn2.err, "wrong number of arguments")
	require.Equal(t, "prev", state2.clientName)
}

func TestClient_GetName_RejectsWrongArity(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	// CLIENT GETNAME extra (3 args total) — GETNAME takes no operand.
	r.client(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("GETNAME"), []byte("extra"),
	}})
	require.Contains(t, conn.err, "wrong number of arguments")
}

func TestClient_ID_RejectsWrongArity(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	// CLIENT ID junk (3 args total) — ID takes no operand.
	r.client(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("ID"), []byte("junk"),
	}})
	require.Contains(t, conn.err, "wrong number of arguments")
}

func TestClient_Info_RejectsWrongArity(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)
	conn := &helloRecordingConn{}

	// CLIENT INFO extra (3 args total) — INFO takes no operand.
	r.client(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("INFO"), []byte("extra"),
	}})
	require.Contains(t, conn.err, "wrong number of arguments")
}

// CLIENT SETINFO must enforce exact arity too; the prior implementation
// returned OK for any arity including zero operands, which silently
// hid client bugs that real Redis would reject as wrong-arity. Pin the
// "missing operands" and "extra operand" cases so a regression cannot
// re-introduce the silent-success behaviour.
func TestClient_SetInfo_RejectsWrongArity(t *testing.T) {
	t.Parallel()

	r := newHelloTestServer(t, true)

	// CLIENT SETINFO with no operands (2 args total).
	conn := &helloRecordingConn{}
	r.client(conn, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETINFO"),
	}})
	require.Contains(t, conn.err, "wrong number of arguments")
	require.NotEqual(t, "OK", conn.str,
		"missing-operand SETINFO must not silently return OK")

	// CLIENT SETINFO attr (3 args total) — missing value.
	conn2 := &helloRecordingConn{}
	r.client(conn2, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETINFO"), []byte("lib-name"),
	}})
	require.Contains(t, conn2.err, "wrong number of arguments")

	// CLIENT SETINFO attr value extra (5 args total) — extra operand.
	conn3 := &helloRecordingConn{}
	r.client(conn3, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETINFO"), []byte("lib-name"), []byte("redis-go"), []byte("extra"),
	}})
	require.Contains(t, conn3.err, "wrong number of arguments")

	// CLIENT SETINFO attr value (4 args total) — accepted shape.
	conn4 := &helloRecordingConn{}
	r.client(conn4, redcon.Command{Args: [][]byte{
		[]byte(cmdClient), []byte("SETINFO"), []byte("lib-name"), []byte("redis-go"),
	}})
	require.Empty(t, conn4.err, "well-formed SETINFO must not produce an error")
	require.Equal(t, "OK", conn4.str, "well-formed SETINFO replies OK")
}
