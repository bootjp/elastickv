package adapter

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/redis/go-redis/v9"
	"github.com/tidwall/redcon"
)

// The connection name marks the first hop on the existing Redis protocol.
// It grants no access. A named connection can only decline further forwarding.
const redisForwardedClientName = "elastickv-forwarded"

var errRedisForwardingRoutePending = errors.New("ERR route cutover pending")

func (r *RedisServer) forwardedRequest(conn redcon.Conn) bool {
	return r.requestAdmission != nil && getConnState(conn).clientName == redisForwardedClientName
}

const (
	defaultRedisLeaderClientPoolSize         = 4
	defaultRedisBlockingLeaderClientPoolSize = 4
	redisLeaderProxyPoolSplitDivisor         = 2
	redisSetMinArgs                          = 3
)

func (r *RedisServer) proxyKeys(pattern []byte, requestContexts ...context.Context) ([]string, error) {
	leader := r.coordinator.RaftLeader()
	if leader == "" {
		return nil, ErrLeaderNotFound
	}

	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		return nil, errors.WithStack(errors.Newf("ERR leader redis address unknown for %s", leader))
	}

	cli := r.getOrCreateLeaderClient(leaderAddr)

	ctx, cancel := context.WithTimeout(r.redisContext(requestContexts...),
		redisDispatchTimeout)
	defer cancel()

	keys, err := cli.Keys(ctx, string(pattern)).Result()
	return keys, errors.WithStack(err)
}

// proxyTransactionToLeader forwards a MULTI/EXEC transaction to the leader
// node and writes the EXEC response array back to conn.
//
//nolint:cyclop // inherent complexity of MULTI/EXEC proxy; refactoring would obscure the protocol flow
func (r *RedisServer) proxyTransactionToLeader(conn redcon.Conn, queue []redcon.Command) {
	leaderAddr, ok := r.resolveLeaderRedisAddr(conn)
	if !ok {
		return
	}
	r.proxyTransactionToLeaderAddr(conn, queue, leaderAddr)
}

func (r *RedisServer) proxyTransactionToLeaderForKey(conn redcon.Conn, routingKey []byte, queue []redcon.Command) {
	leaderAddr, ok := r.resolveLeaderRedisAddrForKey(conn, routingKey)
	if !ok {
		return
	}
	r.proxyTransactionToLeaderAddr(conn, queue, leaderAddr)
}

func (r *RedisServer) proxyTransactionToLeaderAddr(conn redcon.Conn, queue []redcon.Command, leaderAddr string) {
	if r.forwardedRequest(conn) {
		writeRedisError(conn, errRedisForwardingRoutePending)
		return
	}
	cli := r.getOrCreateLeaderClient(leaderAddr)

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()

	cmds, err := r.execTxPipeline(ctx, cli, queue)
	if r.requestAdmission != nil {
		if terminal := ownedProxyTransactionError(err, cmds); terminal != nil {
			writeRedisError(conn, terminal)
			return
		}
	}
	if handleProxyTxnError(conn, err) {
		return
	}
	if handleProxyTxnCommandError(conn, cmds) {
		return
	}
	if r.requestAdmission != nil {
		writeOwnedProxyTxnResults(conn, queue, cmds)
		return
	}
	writeProxyCmdsResult(conn, cmds)
}

// go-redis decodes both simple and bulk strings as string. Recover only the
// status replies defined by the local transaction handlers; GET/SET GET values
// (even the literal "OK") must remain bulk strings. Legacy proxy is unchanged.
func writeOwnedProxyTxnResults(conn redcon.Conn, queue []redcon.Command, cmds []*redis.Cmd) {
	conn.WriteArray(len(cmds))
	for i, cmd := range cmds {
		if i < len(queue) && cmd.Err() == nil && redisTxnReturnsStatus(queue[i]) {
			if value, ok := cmd.Val().(string); ok {
				conn.WriteString(value)
				continue
			}
		}
		writeGoRedisResult(conn, cmd)
	}
}

func redisTxnReturnsStatus(cmd redcon.Command) bool {
	if len(cmd.Args) == 0 {
		return false
	}
	switch strings.ToUpper(string(cmd.Args[0])) {
	case cmdHMSet:
		return true
	case cmdSet:
		if len(cmd.Args) < redisSetMinArgs {
			return false
		}
		for _, arg := range cmd.Args[redisSetMinArgs:] {
			if bytes.EqualFold(arg, []byte("GET")) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func ambiguousProxyTransactionError(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &netErr)
}

func ownedProxyTransactionError(err error, cmds []*redis.Cmd) error {
	if ambiguousProxyTransactionError(err) || isProxyTransactionOutcomeUnknown(err) {
		return errors.Join(kv.ErrTransactionOutcomeUnknown, err)
	}
	// go-redis may copy an EXEC-level error onto every command handle. An
	// unknown transaction outcome is terminal, never a successful array of
	// per-element errors, even though RESP no longer carries the Go error type.
	for _, cmd := range cmds {
		if isProxyTransactionOutcomeUnknown(cmd.Err()) {
			return errors.Join(kv.ErrTransactionOutcomeUnknown, cmd.Err())
		}
	}
	return nil
}

func isProxyTransactionOutcomeUnknown(err error) bool {
	if errors.Is(err, kv.ErrTransactionOutcomeUnknown) {
		return true
	}
	if err == nil {
		return false
	}
	if err.Error() == redisOutcomeUnknownReply {
		return true
	}
	message := strings.TrimPrefix(err.Error(), "ERR ")
	unknown := kv.ErrTransactionOutcomeUnknown.Error()
	// Only the terminal reply failures emitted by writeTerminalFailure may
	// carry a semicolon suffix; arbitrary command errors are not proof.
	tooLarge := unknown + "; " + errRedisReplyTooLarge.Error()
	budget := unknown + "; " + errRedisReplyBudget.Error()
	return message == unknown || message == tooLarge || message == budget || strings.HasPrefix(message, unknown+" ") || strings.HasPrefix(message, unknown+"\n")
}

// resolveLeaderRedisAddr looks up the Redis address of the current Raft leader,
// writes an error reply to conn on failure and returns ("", false).
func (r *RedisServer) resolveLeaderRedisAddr(conn redcon.Conn) (string, bool) {
	leader := r.coordinator.RaftLeader()
	if leader == "" {
		writeRedisError(conn, ErrLeaderNotFound)
		return "", false
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		conn.WriteError(fmt.Sprintf("ERR leader redis address unknown for raft address %s", leader))
		return "", false
	}
	return leaderAddr, true
}

func (r *RedisServer) resolveLeaderRedisAddrForKey(conn redcon.Conn, key []byte) (string, bool) {
	leader := r.coordinator.RaftLeaderForKey(key)
	if leader == "" {
		writeRedisError(conn, ErrLeaderNotFound)
		return "", false
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		conn.WriteError(fmt.Sprintf("ERR leader redis address unknown for raft address %s", leader))
		return "", false
	}
	return leaderAddr, true
}

// execTxPipeline sends queue as a single TxPipelined batch and returns the
// per-command result handles together with any pipeline-level error.
func (r *RedisServer) execTxPipeline(ctx context.Context, cli *redis.Client, queue []redcon.Command) ([]*redis.Cmd, error) {
	if r.requestAdmission != nil {
		// An owned EXEC cannot retry a lost reply under a new target-side MULTI
		// owner. A dedicated client also lets revocation interrupt socket reads
		// without closing a pooled connection belonging to another request.
		owned := redis.NewClient(&redis.Options{Addr: cli.Options().Addr, PoolSize: 1, ClientName: cli.Options().ClientName,
			MaxRetries: -1, ContextTimeoutEnabled: true})
		cancelDone := make(chan struct{})
		stop := context.AfterFunc(ctx, func() { _ = owned.Close(); close(cancelDone) })
		defer func() {
			if !stop() {
				<-cancelDone
			}
			_ = owned.Close()
		}()
		return execRedisTxPipeline(ctx, owned, queue)
	}
	return execRedisTxPipeline(ctx, cli, queue)
}

func execRedisTxPipeline(ctx context.Context, cli *redis.Client, queue []redcon.Command) ([]*redis.Cmd, error) {
	cmds := make([]*redis.Cmd, 0, len(queue))
	_, err := cli.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, cmd := range queue {
			args := make([]interface{}, len(cmd.Args))
			for i, a := range cmd.Args {
				args[i] = a
			}
			cmds = append(cmds, pipe.Do(ctx, args...))
		}
		return nil
	})
	return cmds, errors.WithStack(err)
}

// handleProxyTxnError writes the appropriate reply for terminal pipeline errors
// and returns true when the caller should return early without writing results.
func handleProxyTxnError(conn redcon.Conn, err error) bool {
	// Transaction aborted (WATCH conflict): Redis protocol requires a Null
	// array reply (*-1\r\n), not a null bulk string or an error.
	// redis.Nil is a per-command nil response and must NOT be treated as an
	// EXEC abort — only redis.TxFailedErr signals that.
	if errors.Is(err, redis.TxFailedErr) {
		conn.WriteArray(-1)
		return true
	}
	if isProxyTransactionOutcomeUnknown(err) {
		conn.WriteError(redisOutcomeUnknownReply)
		return true
	}
	// Fatal transport / context error: per-command results are unreliable.
	if err != nil {
		if isRedisHeavyCommandPoolFullError(err) {
			conn.WriteError(errRedisHeavyCommandPoolFull.Error())
			return true
		}
		if isTerminalProxyTxnError(err) {
			writeRedisError(conn, err)
			return true
		}
	}
	return false
}

// handleProxyTxnCommandError promotes transaction-level failures returned
// by the proxied EXEC target to a top-level EXEC error. go-redis can surface a
// target's EXEC-level error on the queued command handles; writing those as
// EXEC array elements makes clients treat leadership churn like command data.
func handleProxyTxnCommandError(conn redcon.Conn, cmds []*redis.Cmd) bool {
	for _, cmd := range cmds {
		err := cmd.Err()
		if err == nil || errors.Is(err, redis.Nil) {
			continue
		}
		if isProxyTransactionOutcomeUnknown(err) {
			conn.WriteError(redisOutcomeUnknownReply)
			return true
		}
		if isRedisHeavyCommandPoolFullError(err) {
			conn.WriteError(errRedisHeavyCommandPoolFull.Error())
			return true
		}
		if isTerminalProxyTxnError(err) {
			writeRedisError(conn, err)
			return true
		}
	}
	return false
}

func isTerminalProxyTxnError(err error) bool {
	return isProxyTransactionOutcomeUnknown(err) ||
		isRedisExecTerminalProxyError(err) ||
		isRedisReadFenceUnavailable(err) ||
		isTransientLeaderRedisError(err) ||
		isRedisNotLeaderReply(err) ||
		isIndeterminateMutationDispatchFailure(err)
}

func isRedisReadFenceUnavailable(err error) bool {
	var reply redis.Error
	return errors.Is(err, kv.ErrTSOCommitFloorUnavailable) ||
		(errors.As(err, &reply) && reply.Error() == redisReadFenceUnavailableReply)
}

func isRedisExecTerminalProxyError(err error) bool {
	return isExactRedisExecTerminalProxyError(err, errRedisExecRouteChangedAfterAmbiguousAttempt) ||
		isExactRedisExecTerminalProxyError(err, errRedisExecSplitShardLeaders) ||
		isExactRedisExecTerminalProxyError(err, errRedisForwardingRoutePending)
}

func isExactRedisExecTerminalProxyError(err error, sentinel error) bool {
	return err != nil &&
		(errors.Is(err, sentinel) || err.Error() == sentinel.Error())
}

// writeProxyCmdsResult writes an EXEC-style array reply for the given pipeline
// command handles. For any other non-nil per-command errors, each cmd carries
// its own result, which is the correct Redis EXEC semantics.
func writeProxyCmdsResult(conn redcon.Conn, cmds []*redis.Cmd) {
	conn.WriteArray(len(cmds))
	for _, cmd := range cmds {
		writeGoRedisResult(conn, cmd)
	}
}

func (r *RedisServer) proxyLRange(key, routingKey []byte, startRaw, endRaw []byte, requestContexts ...context.Context) ([]string, error) {
	leader := r.coordinator.RaftLeaderForKey(routingKey)
	if leader == "" {
		return nil, ErrLeaderNotFound
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		return nil, errors.WithStack(errors.Newf("ERR leader redis address unknown for %s", leader))
	}

	cli := r.getOrCreateLeaderClient(leaderAddr)

	start, err := parseInt(startRaw)
	if err != nil {
		return nil, err
	}
	end, err := parseInt(endRaw)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(r.redisContext(requestContexts...),
		redisDispatchTimeout)
	defer cancel()

	res, err := cli.LRange(ctx, string(key), int64(start), int64(end)).Result()
	return res, errors.WithStack(err)
}

func (r *RedisServer) proxyRPush(key []byte, values [][]byte, requestContexts ...context.Context) (int64, error) {
	leader := r.coordinator.RaftLeaderForKey(redisUserRouteKey(key))
	if leader == "" {
		return 0, ErrLeaderNotFound
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		return 0, errors.WithStack(errors.Newf("ERR leader redis address unknown for %s", leader))
	}

	cli := r.getOrCreateLeaderClient(leaderAddr)

	args := make([]any, 0, len(values))
	for _, v := range values {
		args = append(args, string(v))
	}

	ctx, cancel := context.WithTimeout(r.redisContext(requestContexts...),
		redisDispatchTimeout)
	defer cancel()

	res, err := cli.RPush(ctx, string(key), args...).Result()
	return res, errors.WithStack(err)
}

func (r *RedisServer) proxyLPush(key []byte, values [][]byte, requestContexts ...context.Context) (int64, error) {
	leader := r.coordinator.RaftLeaderForKey(redisUserRouteKey(key))
	if leader == "" {
		return 0, ErrLeaderNotFound
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		return 0, errors.WithStack(errors.Newf("ERR leader redis address unknown for %s", leader))
	}

	cli := r.getOrCreateLeaderClient(leaderAddr)

	args := make([]any, 0, len(values))
	for _, v := range values {
		args = append(args, string(v))
	}

	ctx, cancel := context.WithTimeout(r.redisContext(requestContexts...),
		redisDispatchTimeout)
	defer cancel()

	res, err := cli.LPush(ctx, string(key), args...).Result()
	return res, errors.WithStack(err)
}

// getOrCreateLeaderClient returns a cached go-redis client for the given address,
// creating one if it doesn't exist.
func (r *RedisServer) getOrCreateLeaderClient(addr string) *redis.Client {
	r.leaderClientsMu.RLock()
	cli, ok := r.leaderClients[addr]
	r.leaderClientsMu.RUnlock()
	if ok {
		return cli
	}

	r.leaderClientsMu.Lock()
	defer r.leaderClientsMu.Unlock()
	// Double-check after acquiring write lock.
	if cli, ok = r.leaderClients[addr]; ok {
		return cli
	}
	// A leader may apply a non-idempotent command before its reply is lost.
	// Replaying at the transport layer creates a new request and bypasses
	// request-scoped deduplication, so leave that outcome indeterminate.
	opts := &redis.Options{Addr: addr, PoolSize: r.leaderClientPoolSize(),
		MaxRetries: -1, ContextTimeoutEnabled: r.requestAdmission != nil}
	if r.requestAdmission != nil {
		opts.ClientName = redisForwardedClientName
	}
	cli = redis.NewClient(opts)
	r.leaderClients[addr] = cli
	return cli
}

func (r *RedisServer) getOrCreateBlockingLeaderClient(addr string) *redis.Client {
	r.leaderClientsMu.RLock()
	cli, ok := r.blockingLeaderClients[addr]
	r.leaderClientsMu.RUnlock()
	if ok {
		return cli
	}

	r.leaderClientsMu.Lock()
	defer r.leaderClientsMu.Unlock()
	if cli, ok = r.blockingLeaderClients[addr]; ok {
		return cli
	}
	if r.blockingLeaderClients == nil {
		r.blockingLeaderClients = make(map[string]*redis.Client)
	}
	cli = redis.NewClient(&redis.Options{
		Addr:                  addr,
		PoolSize:              r.blockingLeaderClientPoolSize(),
		MaxRetries:            -1,
		ContextTimeoutEnabled: r.requestAdmission != nil,
	})
	r.blockingLeaderClients[addr] = cli
	return cli
}

func (r *RedisServer) leaderClientPoolSize() int {
	normal, _ := r.leaderProxyPoolSizes()
	return normal
}

func (r *RedisServer) blockingLeaderClientPoolSize() int {
	_, blocking := r.leaderProxyPoolSizes()
	return blocking
}

func (r *RedisServer) leaderProxyPoolSizes() (normal, blocking int) {
	normal = defaultRedisLeaderClientPoolSize
	blocking = defaultRedisBlockingLeaderClientPoolSize
	if r == nil || r.peerLimiter == nil || r.peerLimiter.limit <= 0 {
		return normal, blocking
	}
	limit := r.peerLimiter.limit
	if limit <= 1 {
		return 1, 1
	}
	blocking = limit / redisLeaderProxyPoolSplitDivisor
	if blocking < 1 {
		blocking = 1
	}
	if blocking > defaultRedisBlockingLeaderClientPoolSize {
		blocking = defaultRedisBlockingLeaderClientPoolSize
	}
	normal = limit - blocking
	if normal > defaultRedisLeaderClientPoolSize {
		normal = defaultRedisLeaderClientPoolSize
	}
	if normal < 1 {
		normal = 1
	}
	return normal, blocking
}

// leaderClientForRedisUserKey returns a cached go-redis client connected to
// the leader for the literal Redis user key.
func (r *RedisServer) leaderClientForRedisUserKey(key []byte) (*redis.Client, error) {
	leader := r.coordinator.RaftLeaderForKey(redisUserRouteKey(key))
	if leader == "" {
		return nil, ErrLeaderNotFound
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		return nil, errors.WithStack(errors.Newf("ERR leader redis address unknown for %s", leader))
	}
	return r.getOrCreateLeaderClient(leaderAddr), nil
}

// proxyToLeader forwards a Redis command to the leader and writes the
// response to conn. Returns true if the command was proxied (caller should
// return immediately), false if this node is the leader.
func (r *RedisServer) proxyToLeader(conn redcon.Conn, cmd redcon.Command, key []byte) bool {
	routeKey := redisUserRouteKey(key)
	if r.coordinator.IsLeaderForKey(routeKey) {
		return false
	}
	if r.forwardedRequest(conn) {
		writeRedisError(conn, errRedisForwardingRoutePending)
		return true
	}
	cli, err := r.leaderClientForRedisUserKey(key)
	if err != nil {
		writeRedisError(conn, err)
		return true
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn), redisDispatchTimeout)
	defer cancel()

	args := make([]interface{}, len(cmd.Args))
	for i, a := range cmd.Args {
		args[i] = a
	}
	writeGoRedisResult(conn, cli.Do(ctx, args...))
	return true
}

func (r *RedisServer) proxyBlockingToLeader(conn redcon.Conn, cmd redcon.Command, key []byte) bool {
	routeKey := redisUserRouteKey(key)
	if r.coordinator.IsLeaderForKey(routeKey) {
		return false
	}
	leader := r.coordinator.RaftLeaderForKey(routeKey)
	if leader == "" {
		writeRedisError(conn, ErrLeaderNotFound)
		return true
	}
	leaderAddr, ok := r.leaderRedis[leader]
	if !ok || leaderAddr == "" {
		writeRedisError(conn, errors.Newf("ERR leader redis address unknown for %s", leader))
		return true
	}
	cli := r.getOrCreateBlockingLeaderClient(leaderAddr)

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()

	args := make([]interface{}, len(cmd.Args))
	for i, a := range cmd.Args {
		args[i] = a
	}
	writeGoRedisResult(conn, cli.Do(ctx, args...))
	return true
}

func isRedisHeavyCommandPoolFullError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errRedisHeavyCommandPoolFull) {
		return true
	}
	return err.Error() == errRedisHeavyCommandPoolFull.Error()
}

func writeGoRedisResult(conn redcon.Conn, cmd *redis.Cmd) {
	val, err := cmd.Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			conn.WriteNull()
		} else {
			writeRedisError(conn, err)
		}
		return
	}
	writeGoRedisValue(conn, val)
}

func writeGoRedisValue(conn redcon.Conn, val interface{}) {
	switch v := val.(type) {
	case string:
		conn.WriteBulkString(v)
	case []byte:
		conn.WriteBulk(v)
	case int64:
		conn.WriteInt64(v)
	case bool:
		conn.WriteInt(boolToInt(v))
	case float64:
		conn.WriteBulkString(strconv.FormatFloat(v, 'f', -1, 64))
	case []interface{}:
		writeGoRedisArray(conn, v)
	case nil:
		conn.WriteNull()
	default:
		conn.WriteBulkString(fmt.Sprint(v))
	}
}

func writeGoRedisArray(conn redcon.Conn, arr []interface{}) {
	conn.WriteArray(len(arr))
	for _, item := range arr {
		writeGoRedisValue(conn, item)
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func parseInt(b []byte) (int, error) {
	i, err := strconv.Atoi(string(b))
	return i, errors.WithStack(err)
}

// tryLeaderGet proxies a GET to the current Raft leader, returning the value and
// whether the proxy succeeded.
func (r *RedisServer) tryLeaderGetAtContext(parent context.Context, key []byte, ts uint64) ([]byte, error) {
	addr := r.coordinator.RaftLeaderForKey(key)
	if addr == "" {
		return nil, ErrLeaderNotFound
	}

	conn, err := r.relayConnCache.ConnFor(addr)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	ctx, cancel := context.WithTimeout(parent, redisRelayPublishTimeout)
	defer cancel()

	cli := pb.NewRawKVClient(conn)
	resp, err := cli.RawGet(ctx, &pb.RawGetRequest{Key: key, Ts: ts})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	// Compatibility with older nodes that don't set RawGetResponse.exists:
	// treat any non-nil payload as found even when exists=false.
	if !resp.GetExists() && resp.GetValue() == nil {
		return nil, errors.WithStack(store.ErrKeyNotFound)
	}
	return resp.Value, nil
}

func (r *RedisServer) readValueAt(ctx context.Context, key []byte, readTS uint64) ([]byte, error) {
	ttlKey := key
	nonStringInternal := false
	if userKey := extractRedisInternalUserKey(key); userKey != nil {
		ttlKey = userKey
		// Non-string internal keys (!redis|hash|, !redis|set|, …) can skip the
		// embedded-TTL probe. HLL is reported as a Redis string and now carries
		// inline TTL in its own anchor, so it must use ttlAt's full probe chain.
		nonStringInternal = !bytes.HasPrefix(key, []byte(redisStrPrefix)) &&
			!bytes.HasPrefix(key, []byte(redisHLLPrefix))
	}
	expired, err := r.hasExpired(ctx, ttlKey, readTS, nonStringInternal)
	if err != nil {
		return nil, err
	}
	if expired {
		return nil, errors.WithStack(store.ErrKeyNotFound)
	}

	if r.coordinator.IsLeaderForKey(key) {
		// PR #749 follow-up: caller-supplied ctx (with
		// redisDispatchTimeout from the dispatch handler) replaces
		// r.handlerContext() so VerifyLeaderForKey honours the
		// per-command deadline. Same shape as keys() / FLUSHDB.
		if err := r.coordinator.VerifyLeaderForKey(ctx, key); err != nil {
			return nil, errors.WithStack(err)
		}
		v, err := requestGetAt(ctx, r.store, key, readTS)
		return v, errors.WithStack(err)
	}
	return r.tryLeaderGetAtContext(ctx, key, readTS)
}
