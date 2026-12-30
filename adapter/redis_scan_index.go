package adapter

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"strconv"
	"sync"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
)

const (
	redisIndexCursorBit   = uint64(1) << 63
	redisIndexCursorTTL   = 2 * time.Minute
	redisIndexCursorLimit = 1024
	redisIndexCursorBytes = 16 << 20
)

var errRedisIndexCursor = errors.New("ERR SCAN cursor expired or invalid; restart at 0")

type redisIndexCursor struct {
	view           kv.RedisKeyIndexView
	start, pattern []byte
	expires        time.Time
}

type redisIndexCursors struct {
	mu      sync.Mutex
	entries map[uint64]redisIndexCursor
	bytes   int
}

func (c *redisIndexCursors) lookup(id uint64, now time.Time) (redisIndexCursor, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[id]
	return entry, ok && now.Before(entry.expires)
}

func (c *redisIndexCursors) add(entry redisIndexCursor, now time.Time) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prune(now, entry.view)
	size := len(entry.start) + len(entry.pattern)
	if size > redisIndexCursorBytes {
		return 0, errors.New("ERR SCAN cursor exceeds size limit")
	}
	for len(c.entries) >= redisIndexCursorLimit || size > redisIndexCursorBytes-c.bytes {
		c.evictOldest()
	}
	if c.entries == nil {
		c.entries = make(map[uint64]redisIndexCursor)
	}
	for {
		var random [8]byte
		if _, err := rand.Read(random[:]); err != nil {
			return 0, errors.Wrap(err, "allocate Redis scan cursor")
		}
		id := binary.BigEndian.Uint64(random[:]) | redisIndexCursorBit
		if _, exists := c.entries[id]; exists {
			continue
		}
		entry.pattern = bytes.Clone(entry.pattern)
		entry.expires = now.Add(redisIndexCursorTTL)
		c.entries[id] = entry
		c.bytes += size
		return id, nil
	}
}

func (c *redisIndexCursors) prune(now time.Time, view kv.RedisKeyIndexView) {
	for id, old := range c.entries {
		if !now.Before(old.expires) || old.view != view {
			delete(c.entries, id)
			c.bytes -= len(old.start) + len(old.pattern)
		}
	}
}

func (c *redisIndexCursors) evictOldest() {
	var oldestID uint64
	var oldest redisIndexCursor
	for id, entry := range c.entries {
		if oldestID == 0 || entry.expires.Before(oldest.expires) {
			oldestID, oldest = id, entry
		}
	}
	delete(c.entries, oldestID)
	c.bytes -= len(oldest.start) + len(oldest.pattern)
}

// prepareScan returns true if forwarding, an error or an indexed page
// completed the request. Legacy enumeration reuses the same lease.
func (r *RedisServer) prepareScan(conn redcon.Conn, cursor uint64, pattern []byte, count int) bool {
	indexed := cursor&redisIndexCursorBit != 0 || r.canStartIndexedScan(cursor, pattern)
	if indexed && !r.coordinator.IsLeader() {
		if r.proxyIndexedScan(conn, cursor, pattern, count) {
			return true
		}
		indexed = false
	}
	if err := r.leaseRedisKeyspace(r.handlerContext(conn)); err != nil {
		writeRedisError(conn, err)
		return true
	}
	return indexed && r.tryIndexedScan(conn, cursor, pattern, count)
}

func (r *RedisServer) tryIndexedScan(conn redcon.Conn, cursor uint64, pattern []byte, count int) bool {
	indexCursor := cursor&redisIndexCursorBit != 0
	coverage := r.coveredRedisIndex()
	if coverage == nil && !indexCursor {
		return false
	}
	keys, next, err := r.scanRedisIndex(r.handlerContext(conn), coverage, cursor, pattern, count)
	if !indexCursor && errors.Is(err, errRedisIndexCursor) {
		return false
	}
	if err != nil {
		writeRedisError(conn, err)
	} else {
		writeScanReply(conn, strconv.FormatUint(next, 10), keys)
	}
	return true
}

func (r *RedisServer) canStartIndexedScan(cursor uint64, pattern []byte) bool {
	if cursor != 0 || !r.redisKeyIndexEnabled || !bytes.ContainsRune(pattern, '*') {
		return false
	}
	st, ok := r.store.(interface{ RedisKeyIndexCanRoute() bool })
	return ok && st.RedisKeyIndexCanRoute()
}

func (r *RedisServer) scanRedisIndex(ctx context.Context, coverage *redisKeyIndexCoverage, cursor uint64, pattern []byte, count int) ([][]byte, uint64, error) {
	if coverage == nil {
		return nil, 0, errRedisIndexCursor
	}
	now := time.Now()
	start, end, err := r.redisIndexScanBounds(coverage.view, cursor, pattern, now)
	if err != nil {
		return nil, 0, err
	}
	ctx, read, closeRead, err := r.beginRedisIndexRead(ctx)
	defer closeRead()
	if err != nil {
		return nil, 0, err
	}
	if read.snapshot.Timestamp() < coverage.through {
		return nil, 0, errRedisIndexCursor
	}
	keys, next, err := r.indexedRedisKeyPage(ctx, coverage.view, pattern, start, end, min(count, redisKeysScanPageSize), read)
	if r.coveredRedisIndex() != coverage || errors.Is(err, store.ErrRedisKeyIndexViewChanged) {
		return nil, 0, errRedisIndexCursor
	}
	if err != nil {
		return nil, 0, err
	}
	if next == nil {
		return keys, 0, nil
	}
	token, err := r.redisIndexCursors.add(redisIndexCursor{view: coverage.view, start: next, pattern: pattern}, now)
	return keys, token, err
}

func (r *RedisServer) redisIndexScanBounds(view kv.RedisKeyIndexView, cursor uint64, pattern []byte, now time.Time) ([]byte, []byte, error) {
	start, end := redisIndexBounds(pattern)
	if cursor == 0 {
		return start, end, nil
	}
	entry, ok := r.redisIndexCursors.lookup(cursor, now)
	if !ok || entry.view != view || !bytes.Equal(entry.pattern, pattern) {
		return nil, nil, errRedisIndexCursor
	}
	return entry.start, end, nil
}

func (r *RedisServer) proxyIndexedScan(conn redcon.Conn, cursor uint64, pattern []byte, count int) bool {
	addr := r.leaderRedis[r.coordinator.RaftLeader()]
	if addr == "" {
		if cursor&redisIndexCursorBit == 0 {
			return false
		}
		writeRedisError(conn, errRedisIndexCursor)
		return true
	}
	ctx, cancel := context.WithTimeout(r.handlerContext(conn), redisDispatchTimeout)
	defer cancel()
	keys, next, err := r.getOrCreateLeaderClient(addr).Scan(ctx, cursor, string(pattern), int64(count)).Result()
	if err != nil {
		writeRedisError(conn, err)
		return true
	}
	conn.WriteArray(redisPairWidth)
	conn.WriteBulkString(strconv.FormatUint(next, 10))
	conn.WriteArray(len(keys))
	for _, key := range keys {
		conn.WriteBulkString(key)
	}
	return true
}
