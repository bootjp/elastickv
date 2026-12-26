package adapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/bootjp/elastickv/store"
	cockerrors "github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
)

type zrangeOptions struct {
	withScores bool
	reverse    bool
}

type bzpopminResult struct {
	key   []byte
	entry redisZSetEntry
}

type bzpopminCandidate struct {
	entry     redisZSetEntry
	remaining []redisZSetEntry
	isWide    bool
	isLast    bool
}

const (
	zsetOpsPerEntry        = 2
	bzpopminScoreScanLimit = 2
	// bzpopminIndexProofLimit bounds the key-only scan that proves the score
	// index covers every member. Past it the proof would cost as much as the
	// member scan it exists to avoid, so the probe reports "not authoritative"
	// and lets the member comparison decide instead.
	bzpopminIndexProofLimit = 4096
)

// buildZSetLegacyMigrationElems returns ops that atomically migrate a legacy
// !redis|zset| blob to wide-column !zs|mem| + !zs|scr| keys. Returns nil if no
// legacy blob exists. The base meta key is also written with the migrated count
// so that resolveZSetMeta works correctly after migration.
func (r *RedisServer) buildZSetLegacyMigrationElems(ctx context.Context, key []byte, readTS uint64) ([]*kv.Elem[kv.OP], error) {
	raw, err := requestGetAt(ctx, r.store, redisZSetKey(key), readTS)
	if cockerrors.Is(err, store.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, cockerrors.WithStack(err)
	}
	value, err := unmarshalZSetValue(raw)
	if err != nil {
		return nil, err
	}
	elems := make([]*kv.Elem[kv.OP], 0, len(value.Entries)*zsetOpsPerEntry+setWideColOverhead)
	for _, entry := range value.Entries {
		elems = append(elems,
			&kv.Elem[kv.OP]{
				Op:    kv.Put,
				Key:   store.ZSetMemberKey(key, []byte(entry.Member)),
				Value: store.MarshalZSetScore(entry.Score),
			},
			&kv.Elem[kv.OP]{
				Op:    kv.Put,
				Key:   store.ZSetScoreKey(key, entry.Score, []byte(entry.Member)),
				Value: []byte{},
			},
		)
	}
	ttlMs, expired, err := legacyTTLMillisForMigrationAt(ctx, r.store, key, readTS)
	if err != nil {
		return nil, err
	}
	if expired {
		return legacyExpiredCollectionCleanupElems(key, redisZSetKey(key)), nil
	}
	// Delete the legacy blob.
	elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: redisZSetKey(key)})
	// Write a base meta so that resolveZSetMeta starts from an accurate count.
	elems = append(elems, &kv.Elem[kv.OP]{
		Op:    kv.Put,
		Key:   store.ZSetMetaKey(key),
		Value: store.MarshalZSetMeta(store.ZSetMeta{Len: int64(len(value.Entries)), ExpireAt: ttlMs}),
	})
	return elems, nil
}

// zsetMemberFastScore probes the wide-column score entry for (key,
// member) directly and reports whether it is present and TTL-alive.
// Priority-alignment scope mirrors hashFieldFastLookup: only the
// redisStrKey dual-encoding case is guarded (see
// hasHigherPriorityStringEncoding's narrow-scope caveats). Callers
// must fall back to the full zsetState loader on hit=false to cover
// legacy-blob zsets and nil / WRONGTYPE disambiguation.
//
// Probe ORDER matches hashFieldFastLookup / setMemberFastExists /
// hashFieldFastExists post-PR #565: hit the wide-column score key
// first so the negative case (missing, legacy-blob, wrong-type) does
// not pay the priority-guard seek.
func (r *RedisServer) zsetMemberFastScore(ctx context.Context, key, member []byte, readTS uint64) (score float64, hit, alive bool, err error) {
	raw, err := requestGetAt(ctx, r.store, store.ZSetMemberKey(key, member), readTS)
	if err != nil {
		if cockerrors.Is(err, store.ErrKeyNotFound) {
			return 0, false, false, nil
		}
		return 0, false, false, cockerrors.WithStack(err)
	}
	score, err = store.UnmarshalZSetScore(raw)
	if err != nil {
		return 0, false, false, cockerrors.WithStack(err)
	}
	if higher, hErr := r.hasHigherPriorityStringEncoding(ctx, key, readTS); hErr != nil {
		return 0, false, false, hErr
	} else if higher {
		return 0, false, false, nil
	}
	expired, expErr := r.hasExpired(ctx, key, readTS, true)
	if expErr != nil {
		return 0, false, false, cockerrors.WithStack(expErr)
	}
	return score, true, !expired, nil
}

// zsetRangeByScoreFast streams the score index for key over the
// caller-supplied [startKey, endKey) byte range, returning the
// decoded entries up to offset+limit. This replaces the
// load-the-whole-zset path used by cmdZRangeByScore / cmdZRevRangeByScore
// when the caller has no script-local mutations and the zset is in
// wide-column form. For a delay-queue poll ("next 10 jobs due by
// now") the cost goes from O(N) member GetAts to O(range_width +
// offset + limit) score-index entries.
//
// hit=false means the fast path cannot safely answer (legacy-blob
// zset present, string-encoding corruption, or empty-result case
// where we cannot distinguish "zset is empty in this range" from
// "key exists as another type / is missing"). Callers MUST take
// the slow path on hit=false so keyTypeAt disambiguation fires.
// reason carries the specific hit=false branch so observers can
// subdivide fallback rates for dashboarding; "" when hit=true.
//
// scoreInRange filter is applied post-scan for exclusive bound
// edge cases; the caller supplies precomputed scan bounds that
// over-approximate toward INclusive and lets this helper filter.
func (r *RedisServer) zsetRangeByScoreFast(
	ctx context.Context,
	key, startKey, endKey []byte,
	reverse bool,
	offset, limit int,
	scoreFilter func(float64) bool,
	readTS uint64,
) ([]redisZSetEntry, bool, monitoring.LuaFastPathFallbackReason, error) {
	if eligible, err := r.zsetFastPathEligible(ctx, key, readTS); err != nil || !eligible {
		return nil, false, monitoring.LuaFastPathFallbackIneligible, err
	}
	// Large-offset short-circuit: once offset >= maxWideScanLimit,
	// the fast path can only scan maxWideScanLimit rows then skip all
	// of them -- guaranteed wasted I/O. Defer to the slow path
	// immediately so it can answer from the full member load without
	// the redundant score-index scan.
	if offset >= maxWideScanLimit {
		return nil, false, monitoring.LuaFastPathFallbackLargeOffset, nil
	}
	scanLimit := zsetFastScanLimit(offset, limit)
	if scanLimit <= 0 || bytes.Compare(startKey, endKey) >= 0 {
		hit, reason, err := r.zsetRangeEmptyFastResult(ctx, key, readTS)
		return nil, hit, reason, err
	}
	scanLimit = zsetFastScanLimitWithTieSentinel(scanLimit, limit)
	kvs, err := r.zsetScoreScan(ctx, startKey, endKey, scanLimit, reverse, readTS)
	if err != nil {
		return nil, false, monitoring.LuaFastPathFallbackOther, err
	}
	return r.finalizeZSetFastRange(ctx, key, kvs, reverse, offset, limit, scanLimit, scoreFilter, readTS)
}

// finalizeZSetFastRange runs the post-scan priority guard, decodes
// the candidate score rows into redisZSetEntry, and applies the TTL
// filter. Factored out so zsetRangeByScoreFast stays under the
// cyclomatic-complexity cap.
//
// Takes scanLimit so we can detect a saturated scan: if the scanner
// returned exactly scanLimit rows AND the caller's request is not
// satisfied (unbounded limit, or fewer than offset+limit matching
// entries), there MAY be more entries beyond the scan window. In
// that case we return hit=false so the slow path can produce the
// authoritative answer -- the fast path MUST NOT silently truncate.
// Bounded ranges with duplicate scores also fall back: the MVCC
// timestamp suffix can disturb physical ordering among equal-score
// member keys, so the slow full-load path owns exact LIMIT semantics
// for those ties.
func (r *RedisServer) finalizeZSetFastRange(
	ctx context.Context, key []byte, kvs []*store.KVPair, reverse bool,
	offset, limit, scanLimit int, scoreFilter func(float64) bool, readTS uint64,
) ([]redisZSetEntry, bool, monitoring.LuaFastPathFallbackReason, error) {
	// Priority guard runs after a candidate hit (mirrors post-PR #565
	// ordering). Skip it on empty result -- the empty-result tail
	// handles disambiguation.
	if len(kvs) > 0 {
		if higher, hErr := r.hasHigherPriorityStringEncoding(ctx, key, readTS); hErr != nil {
			return nil, false, monitoring.LuaFastPathFallbackOther, hErr
		} else if higher {
			return nil, false, monitoring.LuaFastPathFallbackWrongType, nil
		}
	}
	entries := decodeZSetScoreRange(key, kvs, scoreFilter)
	// Truncation guard: the raw scanner hit its cap AND the caller did
	// not get a satisfied result. Entries beyond the window may
	// exist; defer to the slow path for correctness.
	if zsetFastPathTruncated(len(kvs), scanLimit, len(entries), offset, limit) {
		return nil, false, monitoring.LuaFastPathFallbackTruncated, nil
	}
	if zsetFastPathNeedsTieFallback(entries, limit) {
		return nil, false, monitoring.LuaFastPathFallbackTruncated, nil
	}
	sortZSetEntries(entries)
	if reverse {
		reverseZSetEntries(entries)
	}
	entries = applyZRangeLimit(entries, offset, limit)
	if len(entries) == 0 {
		hit, reason, err := r.zsetRangeEmptyFastResult(ctx, key, readTS)
		return nil, hit, reason, err
	}
	expired, expErr := r.hasExpired(ctx, key, readTS, true)
	if expErr != nil {
		return nil, false, monitoring.LuaFastPathFallbackOther, cockerrors.WithStack(expErr)
	}
	if expired {
		return nil, true, "", nil
	}
	return entries, true, "", nil
}

// zsetFastPathTruncated reports whether the bounded score-index scan
// may have dropped entries that the caller's request would otherwise
// include. Returns true when the scanner returned the full quota
// (scannedRows == scanLimit) AND the caller's request is still
// unsatisfied (unbounded limit or fewer than offset+limit matching
// entries). In that case the caller must fall back to the slow
// full-load path to get the authoritative result.
func zsetFastPathTruncated(scannedRows, scanLimit, matchingEntries, offset, limit int) bool {
	if scannedRows < scanLimit {
		return false
	}
	if limit < 0 {
		return true
	}
	needed := offset + limit
	if needed < offset || needed > maxWideScanLimit {
		return true
	}
	return matchingEntries < needed
}

// zsetFastPathEligible returns false (without error) when a legacy-
// blob zset is present; the caller must take the slow path so
// ensureZSetLoaded / blob decoding runs.
func (r *RedisServer) zsetFastPathEligible(ctx context.Context, key []byte, readTS uint64) (bool, error) {
	legacyExists, err := requestExistsAt(ctx, r.store, redisZSetKey(key), readTS)
	if err != nil {
		return false, cockerrors.WithStack(err)
	}
	return !legacyExists, nil
}

// zsetFastScanLimit clamps offset+limit to maxWideScanLimit so an
// unbounded or malicious LIMIT cannot force an O(N) scan of a large
// zset. A negative limit means "unbounded" at the Redis level; cap it
// at the collection OOM limit.
//
// Check bounds BEFORE adding to avoid signed-integer overflow on
// hostile input (e.g. a Lua script passing offset=limit=math.MaxInt).
// A wrap would produce a negative scanLimit and cause the caller's
// `scanLimit <= 0` branch to misroute a live zset into the
// empty-result tail.
func zsetFastScanLimit(offset, limit int) int {
	// limit == 0: the caller wants zero entries regardless of offset.
	// Return 0 so the caller's `scanLimit <= 0` branch routes to the
	// empty-result tail (which still runs resolveZSetMeta for proper
	// WRONGTYPE / existence disambiguation) instead of a pointless
	// full-quota scan.
	if limit == 0 {
		return 0
	}
	if limit < 0 {
		return maxWideScanLimit
	}
	if offset >= maxWideScanLimit {
		return maxWideScanLimit
	}
	if limit > maxWideScanLimit-offset {
		return maxWideScanLimit
	}
	return offset + limit
}

func zsetFastScanLimitWithTieSentinel(scanLimit, limit int) int {
	if limit <= 0 || scanLimit >= maxWideScanLimit {
		return scanLimit
	}
	return scanLimit + 1
}

// zsetScoreScan picks Forward / Reverse ScanAt based on direction.
func (r *RedisServer) zsetScoreScan(
	ctx context.Context, startKey, endKey []byte, scanLimit int, reverse bool, readTS uint64,
) ([]*store.KVPair, error) {
	if reverse {
		kvs, err := requestReverseScanAt(ctx, r.store, startKey, endKey, scanLimit, readTS)
		return kvs, cockerrors.WithStack(err)
	}
	kvs, err := requestScanAt(ctx, r.store, startKey, endKey, scanLimit, readTS)
	return kvs, cockerrors.WithStack(err)
}

// decodeZSetScoreRange decodes score-index scan results into
// redisZSetEntry, applying the post-scan score filter for exclusive
// bound edges. Entries that fail to decode are silently dropped --
// they can only appear under data corruption.
func decodeZSetScoreRange(
	key []byte, kvs []*store.KVPair, scoreFilter func(float64) bool,
) []redisZSetEntry {
	entries := make([]redisZSetEntry, 0, len(kvs))
	for _, kv := range kvs {
		score, member, ok := store.ExtractZSetScoreAndMember(kv.Key, key)
		if !ok {
			continue
		}
		if scoreFilter != nil && !scoreFilter(score) {
			continue
		}
		entries = append(entries, redisZSetEntry{Member: string(member), Score: score})
	}
	return entries
}

func zsetFastPathNeedsTieFallback(entries []redisZSetEntry, limit int) bool {
	if limit < 0 {
		return false
	}
	seen := make(map[uint64]struct{}, len(entries))
	for _, entry := range entries {
		bits := math.Float64bits(entry.Score)
		if entry.Score == 0 {
			bits = math.Float64bits(0)
		}
		if _, ok := seen[bits]; ok {
			return true
		}
		seen[bits] = struct{}{}
	}
	return false
}

// zsetRangeEmptyFastResult is the empty-result tail: either the
// score range is genuinely empty on a live zset (return empty +
// hit=true) or the zset does not exist in wide-column form (return
// hit=false so the caller takes the slow path for WRONGTYPE / missing
// disambiguation).
//
// Uses resolveZSetMeta so delta-only wide zsets (a fresh zset whose
// base meta has not been persisted yet, only delta rows) are detected
// as "exists". Using a plain ExistsAt on ZSetMetaKey would miss those
// and force the slow path unnecessarily. Also runs the string-priority
// guard so a corrupted redisStrKey + zset meta surfaces WRONGTYPE via
// the slow path rather than an empty array.
// zsetRangeEmptyFastResult returns (hit, reason, err) for the empty-
// result tail. hit=true means the key is a live zset whose score
// range is simply empty (callers return an empty array and no
// fallback); hit=false carries a specific fallback reason so the
// caller can route its slow-path observation accordingly.
func (r *RedisServer) zsetRangeEmptyFastResult(ctx context.Context, key []byte, readTS uint64) (bool, monitoring.LuaFastPathFallbackReason, error) {
	_, zsetExists, err := r.resolveZSetMeta(ctx, key, readTS)
	if err != nil {
		return false, monitoring.LuaFastPathFallbackOther, cockerrors.WithStack(err)
	}
	if !zsetExists {
		// The key has no ZSet encoding at readTS. Redis semantics:
		//   - key truly absent  → ZRANGEBYSCORE returns empty
		//   - key is another type → ZRANGEBYSCORE returns WRONGTYPE
		// Production metric (PR #572) showed this branch is the
		// hot-path dominant outcome (~96% of ZRANGEBYSCORE calls on
		// BullMQ-style workloads that poll an empty delayed queue).
		// Punting every such call to the slow path repeats the same
		// 3-probe member/meta/delta scan we just did and then
		// re-probes all other types anyway -- pure duplicate I/O.
		//
		// Short-circuit: use keyTypeAt (logical type after TTL check)
		// to distinguish "truly absent" from "wrong type". If None,
		// return hit=true with an empty result -- that is the correct
		// Redis answer and saves the slow-path round-trip. Otherwise
		// fall back so the slow path can produce WRONGTYPE.
		typ, typErr := r.keyTypeAtExpect(ctx, key, readTS, redisTypeZSet)
		if typErr != nil {
			return false, monitoring.LuaFastPathFallbackOther, cockerrors.WithStack(typErr)
		}
		if typ == redisTypeNone {
			return true, "", nil
		}
		return false, monitoring.LuaFastPathFallbackWrongType, nil
	}
	if higher, hErr := r.hasHigherPriorityStringEncoding(ctx, key, readTS); hErr != nil {
		return false, monitoring.LuaFastPathFallbackOther, hErr
	} else if higher {
		return false, monitoring.LuaFastPathFallbackWrongType, nil
	}
	// hasExpired is called for its error-surfacing side effect only:
	// whether the zset is expired or not, a live zset with no members
	// in range returns an empty hit=true result. Keep the call so
	// storage errors during TTL resolution still propagate.
	if _, expErr := r.hasExpired(ctx, key, readTS, true); expErr != nil {
		return false, monitoring.LuaFastPathFallbackOther, cockerrors.WithStack(expErr)
	}
	return true, "", nil
}

type zaddFlags struct {
	nx bool // only add new elements
	xx bool // only update existing elements
	gt bool // only update when new score > current score
	lt bool // only update when new score < current score
}

func parseZAddFlags(args [][]byte) (zaddFlags, int, error) {
	var flags zaddFlags
	i := 2
	for i < len(args) {
		if !flags.applyFlag(strings.ToUpper(string(args[i]))) {
			break
		}
		i++
	}
	if err := flags.validate(); err != nil {
		return zaddFlags{}, 0, err
	}
	return flags, i, nil
}

func (f *zaddFlags) applyFlag(name string) bool {
	switch name {
	case "NX":
		f.nx = true
	case "XX":
		f.xx = true
	case "GT":
		f.gt = true
	case "LT":
		f.lt = true
	default:
		return false
	}
	return true
}

func (f zaddFlags) allows(exists bool, oldScore, newScore float64) bool {
	if (f.nx && exists) || (f.xx && !exists) {
		return false
	}
	return !exists || f.scoreAllowed(oldScore, newScore)
}

func (f zaddFlags) scoreAllowed(oldScore, newScore float64) bool {
	if f.gt && newScore <= oldScore {
		return false
	}
	if f.lt && newScore >= oldScore {
		return false
	}
	return true
}

func (f zaddFlags) validate() error {
	if f.nx && f.xx {
		return fmt.Errorf("ERR XX and NX options at the same time are not compatible")
	}
	if f.nx && (f.gt || f.lt) {
		return fmt.Errorf("ERR GT, LT, and NX options at the same time are not compatible")
	}
	return nil
}

type zaddPair struct {
	score  float64
	member string
}

func parseZAddPairs(remaining [][]byte) ([]zaddPair, error) {
	pairs := make([]zaddPair, 0, len(remaining)/redisPairWidth)
	for i := 0; i < len(remaining); i += redisPairWidth {
		score, err := strconv.ParseFloat(string(remaining[i]), 64)
		if err != nil {
			return nil, fmt.Errorf("parse zadd score: %w", err)
		}
		pairs = append(pairs, zaddPair{score: score, member: string(remaining[i+1])})
	}
	return pairs, nil
}

func (r *RedisServer) zadd(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	flags, pairStart, err := parseZAddFlags(cmd.Args)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	remaining := cmd.Args[pairStart:]
	if len(remaining) == 0 || len(remaining)%redisPairWidth != 0 {
		conn.WriteError("ERR syntax error")
		return
	}
	pairs, err := parseZAddPairs(remaining)
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var added int
	if err := r.retryRedisWrite(ctx, func() error {
		var err error
		added, err = r.zaddTxn(ctx, cmd.Args[1], flags, pairs)
		return err
	}); err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteInt(added)
}

// buildZSetMigrationView extracts member→score from ZSet migration Put elems
// so that applyZAddPair can see migrated members without a store round-trip.
// Returns a map from member name to score; absent members were not migrated.
func buildZSetMigrationView(migrationElems []*kv.Elem[kv.OP], key []byte) map[string]float64 {
	view := make(map[string]float64)
	for _, elem := range migrationElems {
		if elem.Op != kv.Put {
			continue
		}
		m := store.ExtractZSetMemberName(elem.Key, key)
		if m == nil {
			continue
		}
		score, err := store.UnmarshalZSetScore(elem.Value)
		if err == nil {
			view[string(m)] = score
		}
	}
	return view
}

// resolveZSetMemberScore returns the current score and existence for a ZSet
// member. It checks inTxnView first (covers migration elems and earlier pairs
// in the same ZADD call), then falls back to a store GetAt.
func (r *RedisServer) resolveZSetMemberScore(ctx context.Context, memberKey []byte, member string, readTS uint64, inTxnView map[string]float64, ignoreExisting bool) (score float64, exists bool, err error) {
	if s, ok := inTxnView[member]; ok {
		return s, true, nil
	}
	if ignoreExisting {
		return 0, false, nil
	}
	raw, getErr := requestGetAt(ctx, r.store, memberKey, readTS)
	if getErr == nil {
		s, unmarshalErr := store.UnmarshalZSetScore(raw)
		if unmarshalErr != nil {
			return 0, false, cockerrors.WithStack(unmarshalErr)
		}
		return s, true, nil
	}
	if !cockerrors.Is(getErr, store.ErrKeyNotFound) {
		return 0, false, cockerrors.WithStack(getErr)
	}
	return 0, false, nil
}

// applyZAddPair processes one ZADD pair against the wide-column store: reads the
// existing member score (if any), checks the ZADD flags, emits del-old-score /
// put-member / put-score-index ops, and returns the updated elems, the add count
// (0 or 1), and the length delta (0 or +1).
// inTxnView provides an in-transaction view of member→score for members written
// in the same transaction (migration or earlier pairs); checked before GetAt so
// migrated and duplicate members are handled correctly.
func (r *RedisServer) applyZAddPair(ctx context.Context, key []byte, p zaddPair, flags zaddFlags, readTS uint64, elems []*kv.Elem[kv.OP], inTxnView map[string]float64, ignoreExisting bool) ([]*kv.Elem[kv.OP], int, int64, error) {
	memberKey := store.ZSetMemberKey(key, []byte(p.member))
	oldScore, memberExists, err := r.resolveZSetMemberScore(ctx, memberKey, p.member, readTS, inTxnView, ignoreExisting)
	if err != nil {
		return nil, 0, 0, err
	}
	if !flags.allows(memberExists, oldScore, p.score) {
		return elems, 0, 0, nil
	}
	if memberExists {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: store.ZSetScoreKey(key, oldScore, []byte(p.member))})
	}
	elems = append(elems,
		&kv.Elem[kv.OP]{Op: kv.Put, Key: memberKey, Value: store.MarshalZSetScore(p.score)},
		&kv.Elem[kv.OP]{Op: kv.Put, Key: store.ZSetScoreKey(key, p.score, []byte(p.member)), Value: []byte{}},
	)
	// Update inTxnView so subsequent pairs (duplicates) see this write.
	inTxnView[p.member] = p.score
	if memberExists {
		return elems, 0, 0, nil
	}
	return elems, 1, 1, nil
}

func (r *RedisServer) zaddTxn(ctx context.Context, key []byte, flags zaddFlags, pairs []zaddPair) (int, error) {
	readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis zadd: begin read timestamp")
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	base, err := r.prepareZSetWriteBase(ctx, key, readTS, len(pairs))
	if err != nil {
		return 0, err
	}

	startTS := normalizeStartTS(readTS)
	commitTS, err := r.nextCommitTSAfter(ctx, startTS, "zaddTxn: allocate commitTS")
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}

	// Capacity: each pair may produce 3 ops (del old score + put member + put score index),
	// plus migration elems and a delta key.
	elems := make([]*kv.Elem[kv.OP], 0, len(base.cleanupElems)+len(base.migrationElems)+len(pairs)*3+setWideColOverhead) //nolint:mnd // 3 ops per pair
	elems = append(elems, base.cleanupElems...)
	elems = append(elems, base.migrationElems...)

	added := 0
	lenDelta := int64(0)
	for _, p := range pairs {
		var c int
		var d int64
		elems, c, d, err = r.applyZAddPair(ctx, key, p, flags, readTS, elems, base.inTxnView, base.expiredRecreate)
		if err != nil {
			return 0, err
		}
		added += c
		lenDelta += d
	}

	if len(elems) == 0 {
		return 0, nil
	}

	elems = append(elems, redisTxnWideZSetFenceElem(key))
	if lenDelta != 0 {
		deltaVal := store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: lenDelta})
		elems = append(elems, &kv.Elem[kv.OP]{
			Op:    kv.Put,
			Key:   store.ZSetMetaDeltaKey(key, commitTS, 0),
			Value: deltaVal,
		})
	}

	return added, r.dispatchAndSignalZSet(ctx, readTimestamp, commitTS, elems, key,
		redisTxnWideCreateReadKeys(key, base.typ, redisTxnWideZSetFenceKey))
}

type zsetWriteBase struct {
	typ             redisValueType
	cleanupElems    []*kv.Elem[kv.OP]
	migrationElems  []*kv.Elem[kv.OP]
	inTxnView       map[string]float64
	expiredRecreate bool
}

func (r *RedisServer) prepareZSetWriteBase(ctx context.Context, key []byte, readTS uint64, bulkMembers int) (zsetWriteBase, error) {
	typ, err := r.keyTypeOrEmptyAt(ctx, key, readTS, redisTypeZSet)
	if err != nil {
		return zsetWriteBase{}, err
	}
	cleanupElems, expiredRecreate, err := r.expiredCollectionCleanupForRecreate(ctx, key, readTS, typ, redisTypeZSet)
	if err != nil {
		return zsetWriteBase{}, err
	}
	var migrationElems []*kv.Elem[kv.OP]
	skipLegacy := cleanupDeletesLegacyCollection(cleanupElems, key, redisTypeZSet)
	if !expiredRecreate && !skipLegacy {
		migrationElems, err = r.buildZSetLegacyMigrationElems(ctx, key, readTS)
		if err != nil {
			return zsetWriteBase{}, err
		}
	}
	inTxnView := buildZSetMigrationView(migrationElems, key)
	if !expiredRecreate && bulkMembers > 0 {
		inTxnView, err = r.mergeZSetBulkScores(ctx, key, readTS, bulkMembers, inTxnView)
		if err != nil {
			return zsetWriteBase{}, err
		}
	}
	return zsetWriteBase{
		typ:             typ,
		cleanupElems:    cleanupElems,
		migrationElems:  migrationElems,
		inTxnView:       inTxnView,
		expiredRecreate: expiredRecreate,
	}, nil
}

// dispatchAndSignalZSet dispatches the elems through the coordinator
// and, on success, wakes any BZPOPMIN waiter on the same node.
// coordinator.Dispatch blocks until the FSM applies locally, so by
// the time Signal fires the new members are visible at the readTS
// the woken waiter will pick on its next iteration. Pulled out of
// zaddTxn / zincrbyTxn so the parents stay under the cyclop budget
// — the signal step would otherwise add an extra branch on the
// dispatch error path.
func (r *RedisServer) dispatchAndSignalZSet(
	ctx context.Context,
	readTimestamp kv.ReadTimestamp,
	commitTS uint64,
	elems []*kv.Elem[kv.OP],
	zsetKey []byte,
	readKeys [][]byte,
) error {
	readTS := readTimestamp.Timestamp()
	dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
	_, err := kv.DispatchWithReadTimestamp(dispatchCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  normalizeStartTS(readTS),
		CommitTS: commitTS,
		ReadKeys: readKeys,
		Elems:    elems,
	})
	if err != nil {
		return cockerrors.WithStack(err)
	}
	r.zsetWaiters.Signal(zsetKey)
	return nil
}

// zincrbyTxn performs one attempt of ZINCRBY in wide-column format.
// Returns the new score after applying increment.
func (r *RedisServer) zincrbyTxn(ctx context.Context, key []byte, member string, increment float64) (float64, error) {
	readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis zincrby: begin read timestamp")
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	base, err := r.prepareZSetWriteBase(ctx, key, readTS, 0)
	if err != nil {
		return 0, err
	}

	memberKey := store.ZSetMemberKey(key, []byte(member))
	startTS := normalizeStartTS(readTS)
	commitTS, err := r.nextCommitTSAfter(ctx, startTS, "zincrbyTxn: allocate commitTS")
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}

	oldScore, memberExists, err := r.resolveZSetMemberScore(ctx, memberKey, member, readTS, base.inTxnView, base.expiredRecreate)
	if err != nil {
		return 0, err
	}

	newScore := oldScore + increment
	if math.IsNaN(newScore) {
		return 0, errors.New("ERR resulting score is not a number (NaN)")
	}
	elems := make([]*kv.Elem[kv.OP], 0, len(base.cleanupElems)+len(base.migrationElems)+3) //nolint:mnd // del old score + put member + put score index
	elems = append(elems, base.cleanupElems...)
	elems = append(elems, base.migrationElems...)
	if memberExists {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: store.ZSetScoreKey(key, oldScore, []byte(member))})
	}
	elems = append(elems,
		&kv.Elem[kv.OP]{Op: kv.Put, Key: memberKey, Value: store.MarshalZSetScore(newScore)},
		&kv.Elem[kv.OP]{Op: kv.Put, Key: store.ZSetScoreKey(key, newScore, []byte(member)), Value: []byte{}},
		redisTxnWideZSetFenceElem(key),
	)
	if !memberExists {
		deltaVal := store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: 1})
		elems = append(elems, &kv.Elem[kv.OP]{
			Op:    kv.Put,
			Key:   store.ZSetMetaDeltaKey(key, commitTS, 0),
			Value: deltaVal,
		})
	}
	if err := r.dispatchAndSignalZSet(ctx, readTimestamp, commitTS, elems, key,
		redisTxnWideCreateReadKeys(key, base.typ, redisTxnWideZSetFenceKey)); err != nil {
		return 0, err
	}
	return newScore, nil
}

func (r *RedisServer) zincrby(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	increment, err := strconv.ParseFloat(string(cmd.Args[2]), 64)
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var newScore float64
	if err := r.retryRedisWrite(ctx, func() error {
		var txnErr error
		newScore, txnErr = r.zincrbyTxn(ctx, cmd.Args[1], string(cmd.Args[3]), increment)
		return txnErr
	}); err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteBulkString(formatRedisFloat(newScore))
}

func parseZRangeOptions(args [][]byte) (zrangeOptions, error) {
	opts := zrangeOptions{}
	for _, arg := range args {
		switch strings.ToUpper(string(arg)) {
		case "WITHSCORES":
			opts.withScores = true
		case "REV":
			opts.reverse = true
		default:
			return zrangeOptions{}, errors.New("ERR syntax error")
		}
	}
	return opts, nil
}

func reverseZSetEntries(entries []redisZSetEntry) {
	for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
		entries[i], entries[j] = entries[j], entries[i]
	}
}

func writeZRangeReply(conn redcon.Conn, entries []redisZSetEntry, withScores bool) {
	if withScores {
		conn.WriteArray(len(entries) * redisPairWidth)
		for _, entry := range entries {
			conn.WriteBulkString(entry.Member)
			conn.WriteBulkString(formatRedisFloat(entry.Score))
		}
		return
	}

	conn.WriteArray(len(entries))
	for _, entry := range entries {
		conn.WriteBulkString(entry.Member)
	}
}

func removeZSetMembers(members map[string]float64, rawMembers [][]byte) []redisZSetEntry {
	removed := make([]redisZSetEntry, 0, len(rawMembers))
	for _, member := range rawMembers {
		memberKey := string(member)
		if score, ok := members[memberKey]; ok {
			delete(members, memberKey)
			removed = append(removed, redisZSetEntry{Member: memberKey, Score: score})
		}
	}
	return removed
}

func (r *RedisServer) persistZSetEntriesTxn(ctx context.Context, key []byte, readTimestamp kv.ReadTimestamp, entries []redisZSetEntry) error {
	readTS := readTimestamp.Timestamp()
	if len(entries) == 0 {
		elems, _, err := r.deleteLogicalKeyElems(ctx, key, readTS)
		if err != nil {
			return err
		}
		return r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
	}

	memberPrefix := store.ZSetMemberScanPrefix(key)
	memberEnd := store.PrefixScanEnd(memberPrefix)
	probeKVs, probeErr := requestScanAt(ctx, r.store, memberPrefix, memberEnd, 1, readTS)
	if probeErr != nil {
		return cockerrors.WithStack(probeErr)
	}
	if len(probeKVs) > 0 {
		current, _, err := r.loadZSetAt(ctx, key, readTS)
		if err != nil {
			return err
		}
		st := &zsetTxnState{
			members:     zsetEntriesToMap(entries),
			origMembers: zsetEntriesToMap(current.Entries),
			isWide:      true,
			exists:      true,
			dirty:       true,
		}
		elems, lenDelta := buildZSetWideElems(key, st)
		if lenDelta != 0 {
			startTS := normalizeStartTS(readTS)
			commitTS, err := r.nextCommitTSAfter(ctx, startTS, "persistZSetEntriesTxn: allocate commitTS")
			if err != nil {
				return cockerrors.WithStack(err)
			}
			deltaVal := store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: lenDelta})
			elems = append(elems, &kv.Elem[kv.OP]{
				Op:    kv.Put,
				Key:   store.ZSetMetaDeltaKey(key, commitTS, 0),
				Value: deltaVal,
			})
			dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
			_, dispatchErr := kv.DispatchWithReadTimestamp(dispatchCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
				IsTxn:    true,
				StartTS:  startTS,
				CommitTS: commitTS,
				ReadKeys: [][]byte{redisTxnWideZSetFenceKey(key)},
				Elems:    elems,
			})
			return cockerrors.WithStack(dispatchErr)
		}
		return r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
	}

	payload, err := marshalZSetValue(redisZSetValue{Entries: entries})
	if err != nil {
		return err
	}
	return r.dispatchReadTimestampElems(ctx, readTimestamp, []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: redisZSetKey(key), Value: payload},
	})
}

func (r *RedisServer) persistZSetRemovalsTxn(ctx context.Context, key []byte, readTimestamp kv.ReadTimestamp, removed, remaining []redisZSetEntry) error {
	readTS := readTimestamp.Timestamp()
	if len(remaining) == 0 {
		elems, _, err := r.deleteLogicalKeyElems(ctx, key, readTS)
		if err != nil {
			return err
		}
		return r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
	}
	memberPrefix := store.ZSetMemberScanPrefix(key)
	memberEnd := store.PrefixScanEnd(memberPrefix)
	probeKVs, err := requestScanAt(ctx, r.store, memberPrefix, memberEnd, 1, readTS)
	if err != nil {
		return cockerrors.WithStack(err)
	}
	if len(probeKVs) == 0 {
		return r.persistZSetEntriesTxn(ctx, key, readTimestamp, remaining)
	}
	startTS := normalizeStartTS(readTS)
	commitTS, err := r.nextCommitTSAfter(ctx, startTS, "persistZSetRemovalsTxn: allocate commitTS")
	if err != nil {
		return cockerrors.WithStack(err)
	}
	elems := make([]*kv.Elem[kv.OP], 0, len(removed)*zsetOpsPerEntry+1)
	for _, entry := range removed {
		member := []byte(entry.Member)
		elems = append(elems,
			&kv.Elem[kv.OP]{Op: kv.Del, Key: store.ZSetMemberKey(key, member)},
			&kv.Elem[kv.OP]{Op: kv.Del, Key: store.ZSetScoreKey(key, entry.Score, member)},
		)
	}
	deltaVal := store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: -int64(len(removed))})
	elems = append(elems, &kv.Elem[kv.OP]{
		Op:    kv.Put,
		Key:   store.ZSetMetaDeltaKey(key, commitTS, 0),
		Value: deltaVal,
	})
	elems = append(elems, redisTxnWideZSetFenceElem(key))
	dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
	_, dispatchErr := kv.DispatchWithReadTimestamp(dispatchCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  startTS,
		CommitTS: commitTS,
		ReadKeys: [][]byte{redisTxnWideZSetFenceKey(key)},
		Elems:    elems,
	})
	return cockerrors.WithStack(dispatchErr)
}

func (r *RedisServer) zrange(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	start, err := parseInt(cmd.Args[2])
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	stop, err := parseInt(cmd.Args[3])
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	opts, err := parseZRangeOptions(cmd.Args[4:])
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	r.zrangeRead(conn, cmd.Args[1], start, stop, opts)
}

func (r *RedisServer) zrangeRead(conn redcon.Conn, key []byte, start, stop int, opts zrangeOptions) {
	readTS, err := r.leasedSnapshotReadTS(r.handlerContext(conn), key)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	typ, err := r.keyTypeAtExpect(r.handlerContext(conn),
		key, readTS, redisTypeZSet)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if typ == redisTypeNone {
		conn.WriteArray(0)
		return
	}
	if typ != redisTypeZSet {
		conn.WriteError(wrongTypeMessage)
		return
	}

	value, _, err := r.loadZSetAt(r.handlerContext(conn),
		key, readTS)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	entries := append([]redisZSetEntry(nil), value.Entries...)
	if opts.reverse {
		reverseZSetEntries(entries)
	}
	s, e := normalizeRankRange(start, stop, len(entries))
	if e < s {
		conn.WriteArray(0)
		return
	}
	writeZRangeReply(conn, entries[s:e+1], opts.withScores)
}

func (r *RedisServer) zrem(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	r.zremWithTypeProbe(conn, cmd, false)
}

func (r *RedisServer) elasticKVZRemFast(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	r.zremWithTypeProbe(conn, cmd, true)
}

func (r *RedisServer) zremWithTypeProbe(conn redcon.Conn, cmd redcon.Command, fastMiss bool) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var removed int
	if err := r.retryRedisWrite(ctx, func() error {
		readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis zrem: begin read timestamp")
		if err != nil {
			return cockerrors.WithStack(err)
		}
		readTS := readTimestamp.Timestamp()
		typ, err := r.zremTypeAt(ctx, cmd.Args[1], readTS, fastMiss)
		if err != nil {
			return err
		}
		if typ == redisTypeNone {
			removed = 0
			return nil
		}
		if typ != redisTypeZSet {
			return wrongTypeError()
		}
		value, _, err := r.loadZSetAt(ctx, cmd.Args[1], readTS)
		if err != nil {
			return err
		}
		members := zsetEntriesToMap(value.Entries)
		removedEntries := removeZSetMembers(members, cmd.Args[2:])
		removed = len(removedEntries)
		if removed == 0 {
			return nil
		}
		return r.persistZSetRemovalsTxn(ctx, cmd.Args[1], readTimestamp, removedEntries, zsetMapToEntries(members))
	}); err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteInt(removed)
}

func (r *RedisServer) zremTypeAt(ctx context.Context, key []byte, readTS uint64, fastMiss bool) (redisValueType, error) {
	if !fastMiss {
		return r.keyTypeAtExpect(ctx, key, readTS, redisTypeZSet)
	}
	typ, err := r.keyTypeAtExpectFast(ctx, key, readTS, redisTypeZSet)
	if err != nil || typ != redisTypeNone {
		return typ, err
	}
	return r.legacyZSetTypeAt(ctx, key, readTS)
}

func (r *RedisServer) legacyZSetTypeAt(ctx context.Context, key []byte, readTS uint64) (redisValueType, error) {
	exists, err := requestExistsAt(ctx, r.store, redisZSetKey(key), readTS)
	if err != nil {
		return redisTypeNone, cockerrors.WithStack(err)
	}
	if !exists {
		return redisTypeNone, nil
	}
	return r.applyTTLFilter(ctx, key, readTS, redisTypeZSet)
}

func (r *RedisServer) zremrangebyrank(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	start, err := parseInt(cmd.Args[2])
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	stop, err := parseInt(cmd.Args[3])
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var removed int
	if err := r.retryRedisWrite(ctx, func() error {
		readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis zremrangebyrank: begin read timestamp")
		if err != nil {
			return cockerrors.WithStack(err)
		}
		readTS := readTimestamp.Timestamp()
		value, exists, err := r.zsetMutationValueAt(ctx, cmd.Args[1], readTS)
		if err != nil {
			return err
		}
		if !exists {
			removed = 0
			return nil
		}
		s, e := normalizeRankRange(start, stop, len(value.Entries))
		if e < s {
			removed = 0
			return nil
		}
		remaining := append([]redisZSetEntry{}, value.Entries[:s]...)
		remaining = append(remaining, value.Entries[e+1:]...)
		removedEntries := append([]redisZSetEntry(nil), value.Entries[s:e+1]...)
		removed = len(removedEntries)
		return r.persistZSetRemovalsTxn(ctx, cmd.Args[1], readTimestamp, removedEntries, remaining)
	}); err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteInt(removed)
}

func (r *RedisServer) zsetMutationValueAt(
	ctx context.Context,
	key []byte,
	readTS uint64,
) (redisZSetValue, bool, error) {
	typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeZSet)
	if err != nil {
		return redisZSetValue{}, false, err
	}
	if typ == redisTypeNone {
		return redisZSetValue{}, false, nil
	}
	if typ != redisTypeZSet {
		return redisZSetValue{}, false, wrongTypeError()
	}
	value, _, err := r.loadZSetAt(ctx, key, readTS)
	return value, true, err
}

// tryBZPopMinWithMode runs one BZPOPMIN attempt against key. The
// fast flag selects keyTypeAtExpectFast (no slow-path fallback, no
// wrongType detection) when true; the caller MUST guarantee that the
// only mutations since the previous full check are signalling writes
// (ZADD/ZINCRBY for zsetWaiters). bzpopminWaitLoop enforces this by
// running fast=false on the first iteration and after every
// fallback-timer wake or wall-time-bounded re-arm.
func (r *RedisServer) tryBZPopMinWithMode(key []byte, fast bool, requestContexts ...context.Context) (*bzpopminResult, error) {
	ctx, cancel := context.WithTimeout(r.redisContext(requestContexts...),
		redisDispatchTimeout)
	defer cancel()
	// Retire this attempt's snapshots before an empty result enters BLOCK wait.
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()

	var result *bzpopminResult
	err := r.retryRedisWrite(ctx, func() error {
		readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis bzpopmin: begin read timestamp")
		if err != nil {
			return cockerrors.WithStack(err)
		}
		readTS := readTimestamp.Timestamp()
		var typ redisValueType
		var typeErr error
		if fast {
			typ, typeErr = r.keyTypeAtExpectFast(ctx, key, readTS, redisTypeZSet)
		} else {
			typ, typeErr = r.keyTypeAtExpect(ctx, key, readTS, redisTypeZSet)
		}
		if typeErr != nil {
			return typeErr
		}
		if typ == redisTypeNone {
			result = nil
			return nil
		}
		if typ != redisTypeZSet {
			return wrongTypeError()
		}
		candidate, err := r.bzpopminCandidateAt(ctx, key, readTS)
		if err != nil {
			return err
		}
		if candidate == nil {
			result = nil
			return nil
		}
		if err := r.persistBZPopMinResult(ctx, key, readTimestamp, candidate); err != nil {
			return err
		}
		result = &bzpopminResult{key: key, entry: candidate.entry}
		return nil
	})
	return result, err
}

func (r *RedisServer) bzpopminCandidateAt(ctx context.Context, key []byte, readTS uint64) (*bzpopminCandidate, error) {
	scoreCandidate, scoreDecisionFinal, err := r.bzpopminWideScoreCandidateAt(ctx, key, readTS)
	if err != nil {
		return nil, err
	}
	if scoreDecisionFinal {
		return scoreCandidate, nil
	}
	memberCandidate, err := r.bzpopminMemberOnlyCandidateAt(ctx, key, readTS)
	if err != nil {
		return nil, err
	}
	if scoreCandidate != nil && memberCandidate != nil {
		if zsetEntryLess(scoreCandidate.entry, memberCandidate.entry) {
			return scoreCandidate, nil
		}
		return memberCandidate, nil
	}
	if scoreCandidate != nil {
		return scoreCandidate, nil
	}
	if memberCandidate != nil {
		return memberCandidate, nil
	}
	return r.bzpopminLegacyCandidateAt(ctx, key, readTS)
}

func zsetEntryLess(left, right redisZSetEntry) bool {
	if left.Score != right.Score {
		return left.Score < right.Score
	}
	return left.Member < right.Member
}

// bzpopminWideScoreCandidateAt probes the score index and reports whether that
// probe is authoritative for BZPOPMIN. The index owns the ordering only when it
// holds a row for every member the metadata counts, and even then not for
// same-score ties, where Pebble's MVCC suffix can sort prefix-related members
// after longer members.
//
// A visible base zset meta row does not establish that coverage. Ordinary delta
// compaction (DeltaCompactor.zsetHandler -> foldSimpleLenDeltas) folds ZADD
// length deltas into a fresh base meta row and deletes the deltas; it never
// creates the score rows an older member-only wide zset is missing. Taking that
// compacted row as proof let BZPOPMIN return an indexed member ahead of a lower
// unindexed one, and -- once the folded length reached one -- let
// persistBZPopMinResult delete the whole logical key, unindexed members
// included.
func (r *RedisServer) bzpopminWideScoreCandidateAt(ctx context.Context, key []byte, readTS uint64) (*bzpopminCandidate, bool, error) {
	meta, err := r.bzpopminMetaProbeAt(ctx, key, readTS)
	if err != nil {
		return nil, false, err
	}
	scorePrefix := store.ZSetScoreScanPrefix(key)
	scoreEnd := store.PrefixScanEnd(scorePrefix)
	scoreKVs, err := requestScanAt(ctx, r.store, scorePrefix, scoreEnd, bzpopminScoreScanLimit, readTS)
	if err != nil {
		return nil, false, cockerrors.WithStack(err)
	}
	candidate, scoreTie := bzpopminScoreCandidateFromKVs(key, scoreKVs)
	cover, err := r.zsetScoreIndexCoverageAt(ctx, key, readTS)
	if err != nil {
		return nil, false, err
	}
	if candidate != nil {
		candidate.isLast = cover.complete && cover.members == 1
		return candidate, cover.complete && !scoreTie, nil
	}
	// No score rows at all. Reporting the key empty is only safe when no member
	// row is hiding outside the index either. baseExists stays in the condition
	// so a legacy blob, which has no base meta row, still reaches
	// bzpopminLegacyCandidateAt.
	return nil, meta.baseExists && !meta.truncated && meta.len == 0 && cover.members == 0, nil
}

// zsetIndexCoverage is what the score index can be trusted for.
type zsetIndexCoverage struct {
	// complete is true when the score index holds a row for every member row.
	complete bool
	// members is the member-row count, capped just above the proof limit.
	members int
}

// zsetScoreIndexCoverageAt compares the score index against the member rows.
//
// The member rows are the ground truth: every wide-zset writer emits one per
// member, so a member without a score row is a member the index cannot order.
// The metadata length is not usable for this. An older member-only wide zset
// carries no base meta row, so its members are not counted at all; a later ZADD
// adds a length delta, and delta compaction folds that delta into a base row
// whose length counts only the members added since. Comparing the index against
// that length compares two undercounts and concludes coverage that is not there.
//
// Both scans are key-only and bounded. Past the bound the proof would cost as
// much as the member scan it exists to avoid, so coverage is reported false and
// the caller's member comparison -- which is correct either way -- decides.
//
// Truncated metadata is deliberately not consulted. ErrDeltaScanTruncated means
// the length could not be summed from the uncompacted deltas, and this proof
// never reads that length: it compares member rows against score rows. Letting
// truncation veto the proof sent every pop on a high-churn zset -- exactly the
// zsets that accumulate deltas -- through the full member load instead.
func (r *RedisServer) zsetScoreIndexCoverageAt(
	ctx context.Context,
	key []byte,
	readTS uint64,
) (zsetIndexCoverage, error) {
	memberPrefix := store.ZSetMemberScanPrefix(key)
	memberKeys, err := requestScanKeysAt(
		ctx, r.store,
		memberPrefix, store.PrefixScanEnd(memberPrefix), bzpopminIndexProofLimit+1, readTS)
	if err != nil {
		return zsetIndexCoverage{}, cockerrors.WithStack(err)
	}
	cover := zsetIndexCoverage{members: len(memberKeys)}
	if len(memberKeys) == 0 || len(memberKeys) > bzpopminIndexProofLimit {
		return cover, nil
	}
	scorePrefix := store.ZSetScoreScanPrefix(key)
	scoreKeys, err := requestScanKeysAt(
		ctx, r.store,
		scorePrefix, store.PrefixScanEnd(scorePrefix), len(memberKeys), readTS)
	if err != nil {
		return zsetIndexCoverage{}, cockerrors.WithStack(err)
	}
	cover.complete = len(scoreKeys) >= len(memberKeys)
	return cover, nil
}

type bzpopminMetaProbe struct {
	len        int64
	baseExists bool
	truncated  bool
}

func (r *RedisServer) bzpopminMetaProbeAt(ctx context.Context, key []byte, readTS uint64) (bzpopminMetaProbe, error) {
	metaLen, metaExists, err := r.resolveZSetMeta(ctx, key, readTS)
	if err != nil && !errors.Is(err, ErrDeltaScanTruncated) {
		return bzpopminMetaProbe{}, err
	}
	baseExists, baseErr := r.zsetBaseMetaExistsAt(ctx, key, readTS)
	if baseErr != nil {
		return bzpopminMetaProbe{}, baseErr
	}
	return bzpopminMetaProbe{
		len:        metaLen,
		baseExists: metaExists && baseExists,
		truncated:  errors.Is(err, ErrDeltaScanTruncated),
	}, nil
}

func (r *RedisServer) zsetBaseMetaExistsAt(ctx context.Context, key []byte, readTS uint64) (bool, error) {
	_, err := requestGetAt(ctx, r.store, store.ZSetMetaKey(key), readTS)
	if cockerrors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, cockerrors.WithStack(err)
	}
	return true, nil
}

func bzpopminScoreCandidateFromKVs(key []byte, scoreKVs []*store.KVPair) (*bzpopminCandidate, bool) {
	var first *redisZSetEntry
	for _, kv := range scoreKVs {
		score, member, ok := store.ExtractZSetScoreAndMember(kv.Key, key)
		if !ok {
			continue
		}
		entry := redisZSetEntry{Member: string(member), Score: score}
		if first == nil {
			first = &entry
			continue
		}
		return &bzpopminCandidate{entry: *first, isWide: true}, first.Score == score
	}
	if first == nil {
		return nil, false
	}
	return &bzpopminCandidate{entry: *first, isWide: true}, false
}

func (r *RedisServer) bzpopminMemberOnlyCandidateAt(ctx context.Context, key []byte, readTS uint64) (*bzpopminCandidate, error) {
	memberPrefix := store.ZSetMemberScanPrefix(key)
	memberEnd := store.PrefixScanEnd(memberPrefix)
	memberKVs, err := requestScanAt(ctx, r.store, memberPrefix, memberEnd, 1, readTS)
	if err != nil {
		return nil, cockerrors.WithStack(err)
	}
	if len(memberKVs) > 0 {
		value, loadErr := r.loadZSetMembersAt(ctx, key, readTS)
		if loadErr != nil {
			return nil, loadErr
		}
		if len(value.Entries) == 0 {
			return nil, nil
		}
		return &bzpopminCandidate{
			entry:     value.Entries[0],
			remaining: append([]redisZSetEntry(nil), value.Entries[1:]...),
			isWide:    true,
			isLast:    len(value.Entries) == 1,
		}, nil
	}
	return nil, nil
}

func (r *RedisServer) bzpopminLegacyCandidateAt(ctx context.Context, key []byte, readTS uint64) (*bzpopminCandidate, error) {
	raw, err := requestGetAt(ctx, r.store, redisZSetKey(key), readTS)
	if err != nil {
		if cockerrors.Is(err, store.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, cockerrors.WithStack(err)
	}
	value, err := unmarshalZSetValue(raw)
	if err != nil {
		return nil, err
	}
	if len(value.Entries) == 0 {
		return nil, nil
	}
	return &bzpopminCandidate{
		entry:     value.Entries[0],
		remaining: append([]redisZSetEntry(nil), value.Entries[1:]...),
		isLast:    len(value.Entries) == 1,
	}, nil
}

// persistBZPopMinResult takes the ReadTimestamp rather than a bare uint64: the
// write it dispatches has to carry the dispatch voucher for the timestamp the
// pop was decided at, or the coordinator cannot tell this commit apart from one
// that picked its own read timestamp.
func (r *RedisServer) persistBZPopMinResult(
	ctx context.Context,
	key []byte,
	readTimestamp kv.ReadTimestamp,
	candidate *bzpopminCandidate,
) error {
	if candidate == nil {
		return nil
	}
	readTS := readTimestamp.Timestamp()
	if candidate.isLast {
		elems, _, err := r.deleteLogicalKeyElems(ctx, key, readTS)
		if err != nil {
			return err
		}
		return r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
	}
	if candidate.isWide {
		// Wide-column: delete the popped member key + score index, emit delta -1.
		startTS := normalizeStartTS(readTS)
		commitTS, err := r.nextCommitTSAfter(ctx, startTS, "persistBZPopMinResult: allocate commitTS")
		if err != nil {
			return cockerrors.WithStack(err)
		}
		deltaVal := store.MarshalZSetMetaDelta(store.ZSetMetaDelta{LenDelta: -1})
		elems := []*kv.Elem[kv.OP]{
			{Op: kv.Del, Key: store.ZSetMemberKey(key, []byte(candidate.entry.Member))},
			{Op: kv.Del, Key: store.ZSetScoreKey(key, candidate.entry.Score, []byte(candidate.entry.Member))},
			{Op: kv.Put, Key: store.ZSetMetaDeltaKey(key, commitTS, 0), Value: deltaVal},
			redisTxnWideZSetFenceElem(key),
		}
		dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
		_, dispatchErr := kv.DispatchWithReadTimestamp(dispatchCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
			IsTxn:    true,
			StartTS:  startTS,
			CommitTS: commitTS,
			ReadKeys: [][]byte{redisTxnWideZSetFenceKey(key)},
			Elems:    elems,
		})
		return cockerrors.WithStack(dispatchErr)
	}
	// Legacy blob: write back all remaining entries.
	payload, err := marshalZSetValue(redisZSetValue{Entries: candidate.remaining})
	if err != nil {
		return err
	}
	return r.dispatchReadTimestampElems(ctx, readTimestamp, []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: redisZSetKey(key), Value: payload},
	})
}

func (r *RedisServer) bzpopmin(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyBlockingToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	timeoutSeconds, err := strconv.ParseFloat(string(cmd.Args[len(cmd.Args)-1]), 64)
	if err != nil || timeoutSeconds < 0 {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	// timeout=0 means infinite wait in Redis; cap at redisDispatchTimeout to prevent goroutine leak.
	if timeoutSeconds == 0 {
		timeoutSeconds = redisDispatchTimeout.Seconds()
	}
	deadline := time.Now().Add(time.Duration(timeoutSeconds * float64(time.Second)))

	keys := cmd.Args[1 : len(cmd.Args)-1]
	r.bzpopminWaitLoop(conn, keys, deadline)
}

// bzpopminWaitLoop runs the BLOCK-window wait loop. Extracted from
// bzpopmin so the parent function stays under the cyclop budget.
// Uses an event-driven signal from the in-process ZADD / ZINCRBY
// path with a fallback timer for paths that bypass the signal.
//
// Registration happens BEFORE the first tryBZPopMin so a signal that
// fires between the check and the wait cannot be lost: the buffered
// channel holds it, and the next select wakes immediately.
func (r *RedisServer) bzpopminWaitLoop(conn redcon.Conn, keys [][]byte, deadline time.Time) {
	handlerCtx := r.handlerContext(conn)

	w, release := r.zsetWaiters.Register(keys)
	defer release()
	// fast tracks whether the next iteration may skip the wrongType
	// slow probe. The first iteration is always full so an existing
	// wrongType key surfaces an immediate WRONGTYPE; subsequent
	// iterations after a fast-safe signal-driven wake skip the wrongType
	// detection. The post-Dispatch local ZADD / ZINCRBY signal is
	// fast-safe; broad FSM apply notifications use SignalFull so they
	// force the next iteration back through the full wrongType check.
	//
	// lastFullCheck wall-time-bounds how long the fast mode can stay
	// active under sustained signal pressure. Without this gate, a
	// hot key whose zsetWaiters.Signal fires faster than each
	// bzpopminTryAllKeys round finishes can keep waiterC perpetually
	// full, starving the fallback timer and letting a wrongType
	// write on a co-registered key (multi-key BZPOPMIN) go
	// undetected for the entire BLOCK window. Demoting `fast` back
	// to false after the configured block fallback elapses since the last
	// full check restores the #666 ceiling: WRONGTYPE on any
	// registered key surfaces within ~one fallback interval
	// regardless of signal rate. See
	// TestRedis_BZPopMinDetectsWrongTypeUnderSignalLoad for the
	// regression scenario.
	fast := false
	lastFullCheck := time.Now()
	for {
		if handlerCtx.Err() != nil {
			conn.WriteArray(-1)
			return
		}
		var done bool
		if ok := r.runWithHeavyCommandSlot(func() {
			done = r.bzpopminTryAllKeys(conn, keys, fast)
		}); !ok {
			conn.WriteError(errRedisHeavyCommandPoolFull.Error())
			return
		}
		if done {
			return
		}
		if !fast {
			lastFullCheck = time.Now()
		}
		if !time.Now().Before(deadline) {
			conn.WriteArray(-1)
			return
		}
		signaled := waitForBlockedCommandUpdate(handlerCtx, w, deadline, r.blockWaitFallback)
		fast = signaled && time.Since(lastFullCheck) < r.blockWaitFallback
	}
}

// bzpopminTryAllKeys runs one tryBZPopMinWithMode pass across keys.
// Returns true when a result was written (success or terminal error)
// and the caller should stop the loop, false to continue waiting.
// The fast flag is forwarded to tryBZPopMinWithMode: true selects the
// fast-safe signal-driven-wake path (skips wrongType detection); false selects
// the full check.
func (r *RedisServer) bzpopminTryAllKeys(conn redcon.Conn, keys [][]byte, fast bool) bool {
	for _, key := range keys {
		r.observeBlockingRedisKeys(r.handlerContext(conn), [][]byte{key})
		result, err := r.tryBZPopMinWithMode(key, fast, r.handlerContext(conn))
		if err != nil {
			writeRedisError(conn, err)
			return true
		}
		if result == nil {
			continue
		}
		conn.WriteArray(redisTripletWidth)
		conn.WriteBulk(result.key)
		conn.WriteBulkString(result.entry.Member)
		conn.WriteBulkString(formatRedisFloat(result.entry.Score))
		return true
	}
	return false
}

// waitForBlockedCommandUpdate blocks until one of: a write signal
// arrives, the fallback poll tick fires, the parent handlerCtx is
// cancelled, or the BLOCK deadline elapses — whichever happens first.
// The fallback bounds latency for write paths that do not signal (Lua
// flush, follower-applied entries); it cannot exceed the remaining
// BLOCK window so the deadline branch in the caller's loop top always
// gets a chance to fire when the BLOCK expires. Shared by every
// blocking-command wait loop (XREAD BLOCK, BZPOPMIN today; BLPOP /
// BRPOP / BLMOVE in follow-ups) — the keyWaiterRegistry that produces
// waiterC is per-domain (streamWaiters vs zsetWaiters), but the
// timer-and-select shape is identical.
//
// Returns true iff the wake came from a fast-safe producer Signal. False on
// fallback-timer fire, handlerCtx cancellation, or SignalFull. Callers that have
// a signal-implied invariant (e.g., "only ZADD / ZINCRBY fires
// zsetWaiters.Signal") can use the return value to pick a faster re-check on
// the next iteration; fallback and SignalFull wakes always need the full check
// because writes that bypass fast-safe Signal (Lua flush, follower-applied
// entries, wrongType-introducing commands) may be observable only through those
// paths.
func waitForBlockedCommandUpdate(handlerCtx context.Context, waiter *keyWaiter, deadline time.Time, fallbackInterval time.Duration) bool {
	fallback := fallbackInterval
	if fallback <= 0 {
		fallback = defaultRedisBlockWaitFallback
	}
	if remaining := time.Until(deadline); remaining < fallback {
		fallback = remaining
	}
	timer := time.NewTimer(fallback)
	defer func() {
		if !timer.Stop() {
			// The timer either fired (its case won and the channel
			// was drained inline by select) or is still buffering
			// the tick (waiter / handlerCtx won the race); drain
			// the channel non-blocking so timer GC is clean.
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case <-waiter.C:
		return waiter.fastSignalAllowed()
	case <-timer.C:
		return false
	case <-handlerCtx.Done():
		return false
	}
}
