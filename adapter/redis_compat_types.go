package adapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// redisStrEncoding constants for the new magic+version prefixed string format.
// Format: [0xFF 0x01][flags(1)][expireAtMs(8, present iff has_ttl)][user value]
const (
	redisStrMagic      = byte(0xFF)
	redisStrVersion    = byte(0x01)
	redisStrHasTTL     = byte(0x01)
	redisStrBaseHeader = 3 // magic(1) + version(1) + flags(1)
)

const (
	redisHLLMagic      = byte(0xFF)
	redisHLLVersion    = byte(0x02)
	redisHLLHasTTL     = byte(0x01)
	redisHLLBaseHeader = 3 // magic(1) + version(1) + flags(1)
)

// encodeRedisStr encodes a Redis string value with optional TTL.
// New format: [0xFF 0x01][flags][expireAtMs(8, optional)][user value]
func encodeRedisStr(value []byte, expireAt *time.Time) []byte {
	flags := byte(0)
	headerLen := redisStrBaseHeader
	if expireAt != nil {
		flags = redisStrHasTTL
		headerLen += redisUint64Bytes
	}
	buf := make([]byte, headerLen+len(value))
	buf[0] = redisStrMagic
	buf[1] = redisStrVersion
	buf[2] = flags
	if expireAt != nil {
		ms := max(expireAt.UnixMilli(), 0)
		binary.BigEndian.PutUint64(buf[redisStrBaseHeader:redisStrBaseHeader+redisUint64Bytes], uint64(ms)) // #nosec G115
		copy(buf[redisStrBaseHeader+redisUint64Bytes:], value)
	} else {
		copy(buf[redisStrBaseHeader:], value)
	}
	return buf
}

// decodeRedisStr decodes a Redis string value.
// For new format (magic prefix 0xFF 0x01): returns user value and optional expireAt.
// For legacy format (no magic): returns raw bytes as user value with nil expireAt.
func decodeRedisStr(raw []byte) (value []byte, expireAt *time.Time, err error) {
	if isNewRedisStrFormat(raw) {
		if len(raw) < redisStrBaseHeader {
			return nil, nil, errors.New("invalid encoded string: too short")
		}
		flags := raw[2]
		rest := raw[redisStrBaseHeader:]
		if flags&redisStrHasTTL != 0 {
			if len(rest) < redisUint64Bytes {
				return nil, nil, errors.New("invalid encoded string: missing TTL bytes")
			}
			ms := min(binary.BigEndian.Uint64(rest[:redisUint64Bytes]), math.MaxInt64)
			t := time.UnixMilli(int64(ms)) // #nosec G115
			return rest[redisUint64Bytes:], &t, nil
		}
		return rest, nil, nil
	}
	// Legacy format: raw bytes with no TTL header.
	return raw, nil, nil
}

// isNewRedisStrFormat reports whether raw uses the new magic+version prefix.
func isNewRedisStrFormat(raw []byte) bool {
	return len(raw) >= 2 && raw[0] == redisStrMagic && raw[1] == redisStrVersion
}

func encodeRedisHLL(value redisSetValue, expireAt *time.Time) ([]byte, error) {
	payload, err := marshalSetValue(value)
	if err != nil {
		return nil, err
	}
	flags := byte(0)
	headerLen := redisHLLBaseHeader
	if expireAt != nil {
		flags = redisHLLHasTTL
		headerLen += redisUint64Bytes
	}
	buf := make([]byte, headerLen+len(payload))
	buf[0] = redisHLLMagic
	buf[1] = redisHLLVersion
	buf[2] = flags
	if expireAt != nil {
		ms := max(expireAt.UnixMilli(), 0)
		binary.BigEndian.PutUint64(buf[redisHLLBaseHeader:redisHLLBaseHeader+redisUint64Bytes], uint64(ms)) // #nosec G115
		copy(buf[redisHLLBaseHeader+redisUint64Bytes:], payload)
	} else {
		copy(buf[redisHLLBaseHeader:], payload)
	}
	return buf, nil
}

func decodeRedisHLL(raw []byte) (value redisSetValue, expireAt *time.Time, embedded bool, err error) {
	if !isNewRedisHLLFormat(raw) {
		value, err := unmarshalSetValue(raw)
		return value, nil, false, err
	}
	if len(raw) < redisHLLBaseHeader {
		return redisSetValue{}, nil, true, errors.New("invalid encoded hll: too short")
	}
	flags := raw[2]
	rest := raw[redisHLLBaseHeader:]
	if flags&redisHLLHasTTL != 0 {
		if len(rest) < redisUint64Bytes {
			return redisSetValue{}, nil, true, errors.New("invalid encoded hll: missing TTL bytes")
		}
		ms := min(binary.BigEndian.Uint64(rest[:redisUint64Bytes]), math.MaxInt64)
		t := time.UnixMilli(int64(ms)) // #nosec G115
		expireAt = &t
		rest = rest[redisUint64Bytes:]
	}
	value, err = unmarshalSetValue(rest)
	return value, expireAt, true, err
}

func isNewRedisHLLFormat(raw []byte) bool {
	return len(raw) >= 2 && raw[0] == redisHLLMagic && raw[1] == redisHLLVersion
}

const (
	redisStrPrefix    = "!redis|str|"
	redisHashPrefix   = "!redis|hash|"
	redisSetPrefix    = "!redis|set|"
	redisZSetPrefix   = "!redis|zset|"
	redisHLLPrefix    = "!redis|hll|"
	redisStreamPrefix = "!redis|stream|"
	redisTTLPrefix    = "!redis|ttl|"
	redisRoutePrefix  = "!redis|route|"
)

var redisInternalPrefixes = []string{
	redisStrPrefix,
	redisHashPrefix,
	redisSetPrefix,
	redisHLLPrefix,
	redisZSetPrefix,
	redisStreamPrefix,
	// New entry-per-key stream layout. The meta prefix is included so
	// bounded pattern scans (KEYS foo*) can locate migrated streams via
	// their meta records; the entry prefix is *not* listed here because
	// every meta maps to one logical key, whereas a single stream can
	// have millions of entries — we expose each stream once, via its
	// meta, to avoid exploding the KEYS output.
	store.StreamMetaPrefix,
}

const (
	redisUint64Bytes = 8
)

type redisValueType string

const (
	redisTypeNone   redisValueType = "none"
	redisTypeString redisValueType = "string"
	redisTypeList   redisValueType = "list"
	redisTypeHash   redisValueType = "hash"
	redisTypeSet    redisValueType = "set"
	redisTypeZSet   redisValueType = "zset"
	redisTypeStream redisValueType = "stream"
)

// isNonStringCollectionType reports whether typ is a collection type (list,
// hash, set, zset, stream) — i.e. not none and not string. Used to decide
// whether TTL must be stored in a separate !redis|ttl| key rather than
// embedded in the value.
func isNonStringCollectionType(typ redisValueType) bool {
	return typ != redisTypeNone && typ != redisTypeString
}

type redisHashValue map[string]string

type redisSetValue struct {
	Members []string `json:"members,omitempty"`
}

type redisZSetEntry struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
}

type redisZSetValue struct {
	Entries []redisZSetEntry `json:"entries,omitempty"`
}

type redisStreamEntry struct {
	ID     string   `json:"id"`
	Fields []string `json:"fields,omitempty"`

	parsedID      redisStreamID
	parsedIDValid bool
}

type redisStreamValue struct {
	Entries []redisStreamEntry `json:"entries,omitempty"`
}

type redisStreamID struct {
	ms  uint64
	seq uint64
}

func redisStrKey(userKey []byte) []byte {
	return append([]byte(redisStrPrefix), userKey...)
}

func redisHashKey(userKey []byte) []byte {
	return append([]byte(redisHashPrefix), userKey...)
}

func redisSetKey(userKey []byte) []byte {
	return append([]byte(redisSetPrefix), userKey...)
}

func redisHLLKey(userKey []byte) []byte {
	return append([]byte(redisHLLPrefix), userKey...)
}

func redisZSetKey(userKey []byte) []byte {
	return append([]byte(redisZSetPrefix), userKey...)
}

// redisStreamKey is the legacy single-blob stream key. New writes use the
// entry-per-key layout under store.StreamMetaKey / store.StreamEntryKey.
// This helper survives only to keep the dual-read migration path working.
//
// Deprecated: remove once elastickv_stream_legacy_format_reads_total stays
// at zero for long enough to guarantee no in-flight legacy streams exist.
func redisStreamKey(userKey []byte) []byte {
	return append([]byte(redisStreamPrefix), userKey...)
}

func redisTTLKey(userKey []byte) []byte {
	return append([]byte(redisTTLPrefix), userKey...)
}

// redisUserRouteKey routes a literal Redis user key without recursively
// decoding bytes that happen to look like another internal storage key.
func redisUserRouteKey(userKey []byte) []byte {
	return append([]byte(redisRoutePrefix), userKey...)
}

func redisExactSetStorageKey(kind string, userKey []byte) []byte {
	switch kind {
	case setKind:
		return redisSetKey(userKey)
	case hllKind:
		return redisHLLKey(userKey)
	default:
		return nil
	}
}

func isRedisTTLKey(key []byte) bool {
	return bytes.HasPrefix(key, []byte(redisTTLPrefix))
}

// knownInternalPrefixes lists all key namespace prefixes used by internal
// subsystems. Keys matching any of these prefixes are never legacy Redis
// string keys and must be preserved by migration operations.
//
// The stream namespace lists its two concrete prefixes (!stream|meta| and
// !stream|entry|) rather than the !stream| umbrella, because a user key
// like "!stream|foo" — entirely legitimate from a Redis-protocol standpoint
// — is NOT internal and must continue to flow through redisStrKey() in
// txnContext.load. A blanket !stream| prefix would misclassify such keys
// and either return missing data or write into the internal namespace.
var knownInternalPrefixes = [][]byte{
	[]byte("!redis|"),
	[]byte("!lst|"),
	[]byte("!txn|"),
	[]byte("!ddb|"),
	[]byte("!s3|"),
	[]byte("!s3route|"),
	[]byte("!sqs|"),
	[]byte("!fs|"),
	[]byte("!migstage|"),
	[]byte("!migwrite|"),
	[]byte("!migfence|"),
	[]byte("!encryption|"),
	[]byte("!dist|"),
	[]byte("!zs|"),
	[]byte("!hs|"),
	[]byte("!st|"),
	[]byte(store.StreamMetaPrefix),
	[]byte(store.StreamEntryPrefix),
}

func isKnownInternalKey(key []byte) bool {
	if len(key) == 0 || key[0] != '!' {
		return false
	}
	for _, prefix := range knownInternalPrefixes {
		if bytes.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// redisInternalTrimPrefixes is the fixed ordered list of plain-prefix
// internal namespaces whose logical user key is just the bytes after the
// prefix. It's used by extractRedisInternalUserKey to keep the cyclomatic
// complexity below the package cap; the extra table indirection costs
// nothing because every entry is a string constant.
var redisInternalTrimPrefixes = []string{
	redisStrPrefix,
	redisHashPrefix,
	redisSetPrefix,
	redisZSetPrefix,
	redisHLLPrefix,
	redisStreamPrefix,
}

// redisInternalTrimPrefixBytes is a pre-allocated [][]byte mirror of
// redisInternalTrimPrefixes so extractRedisInternalUserKey does not
// allocate a new []byte on every call.
var redisInternalTrimPrefixBytes = func() [][]byte {
	out := make([][]byte, len(redisInternalTrimPrefixes))
	for i, s := range redisInternalTrimPrefixes {
		out[i] = []byte(s)
	}
	return out
}()

// redisTTLPrefixBytes is the pre-allocated []byte form of redisTTLPrefix.
var redisTTLPrefixBytes = []byte(redisTTLPrefix)

func extractRedisInternalUserKey(key []byte) []byte {
	for _, prefix := range redisInternalTrimPrefixBytes {
		if bytes.HasPrefix(key, prefix) {
			return bytes.TrimPrefix(key, prefix)
		}
	}
	// Post-migration streams: both meta and entry keys reverse-map to the
	// logical user key so coordinator routing (doGetAtContext) resolves to the
	// correct stream. KEYS/SCAN visibility is separately gated by
	// streamWideColumnVisibleUserKey which returns (nil, true) for entry
	// keys, so this path is never reached from the key-enumeration code.
	// redisTTLPrefix is internal-only.
	switch {
	case store.IsStreamMetaKey(key):
		return store.ExtractStreamUserKeyFromMeta(key)
	case store.IsStreamEntryKey(key):
		return store.ExtractStreamUserKeyFromEntry(key)
	case bytes.HasPrefix(key, redisTTLPrefixBytes):
		return nil
	default:
		return nil
	}
}

func newRedisStreamEntry(id string, fields []string) redisStreamEntry {
	entry := redisStreamEntry{ID: id, Fields: fields}
	entry.cacheParsedID()
	return entry
}

func (e *redisStreamEntry) cacheParsedID() {
	e.parsedID, e.parsedIDValid = tryParseRedisStreamID(e.ID)
}

func encodeRedisTTL(expireAt time.Time) []byte {
	ms := max(expireAt.UnixMilli(), 0)
	buf := make([]byte, redisUint64Bytes)
	binary.BigEndian.PutUint64(buf, uint64(ms)) // #nosec G115 -- ms is clamped to non-negative int64 range.
	return buf
}

func decodeRedisTTL(raw []byte) (time.Time, error) {
	if len(raw) != redisUint64Bytes {
		return time.Time{}, errors.WithStack(errors.Newf("invalid ttl length %d", len(raw)))
	}
	ms := min(binary.BigEndian.Uint64(raw), math.MaxInt64)
	return time.UnixMilli(int64(ms)), nil // #nosec G115 -- ms <= MaxInt64 is guaranteed by the check above.
}

func (r *RedisServer) ttlAt(ctx context.Context, userKey []byte, readTS uint64) (*time.Time, error) {
	// For string keys with new encoding: TTL is embedded in the string value.
	// Trust only the embedded TTL; do not fall back to !redis|ttl| for new-format strings.
	raw, err := requestGetAt(ctx, r.store, redisStrKey(userKey), readTS)
	if err == nil {
		if isNewRedisStrFormat(raw) {
			_, expireAt, decErr := decodeRedisStr(raw)
			return expireAt, decErr
		}
		// Legacy string format: fall through to !redis|ttl| key.
	} else if !errors.Is(err, store.ErrKeyNotFound) {
		return nil, errors.WithStack(err)
	}

	if ttl, found, hllErr := r.hllTTLAt(ctx, userKey, readTS); hllErr != nil || found {
		return ttl, hllErr
	}
	if ttl, found, collErr := r.collectionTTLAt(ctx, userKey, readTS); collErr != nil || found {
		return ttl, collErr
	}
	if r.disableLegacyTTLReadFallback {
		return nil, nil
	}
	return r.legacyIndexTTLAt(ctx, userKey, readTS)
}

func hllInlineTTL(raw []byte) (*time.Time, bool, error) {
	_, ttl, embedded, err := decodeRedisHLL(raw)
	return ttl, embedded, err
}

func (r *RedisServer) hllTTLAt(ctx context.Context, userKey []byte, readTS uint64) (*time.Time, bool, error) {
	raw, err := requestGetAt(ctx, r.store, redisHLLKey(userKey), readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, errors.WithStack(err)
	}
	ttl, embedded, err := hllInlineTTL(raw)
	if err != nil {
		return nil, true, err
	}
	if embedded {
		return ttl, true, nil
	}
	if r.disableLegacyTTLReadFallback {
		return nil, true, nil
	}
	ttl, err = r.legacyIndexTTLAt(ctx, userKey, readTS)
	return ttl, true, err
}

// legacyIndexTTLAt reads the TTL from the !redis|ttl| secondary index only.
// Use this on non-string paths where the embedded-TTL probe would always miss.
func (r *RedisServer) legacyIndexTTLAt(ctx context.Context, userKey []byte, readTS uint64) (*time.Time, error) {
	raw, err := requestGetAt(ctx, r.store, redisTTLKey(userKey), readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, errors.WithStack(err)
	}
	ttl, err := decodeRedisTTL(raw)
	if err != nil {
		return nil, err
	}
	return &ttl, nil
}

// hasExpired checks TTL expiry. When nonStringOnly is true, string and HLL
// probes are skipped; collection metadata is checked first, then the legacy
// !redis|ttl| index is used for old metadata during the migration window.
func (r *RedisServer) hasExpired(ctx context.Context, userKey []byte, readTS uint64, nonStringOnly bool) (bool, error) {
	var (
		ttl *time.Time
		err error
	)
	if nonStringOnly {
		var found bool
		ttl, found, err = r.collectionTTLAt(ctx, userKey, readTS)
		if err == nil && !found && !r.disableLegacyTTLReadFallback {
			ttl, err = r.legacyIndexTTLAt(ctx, userKey, readTS)
		}
	} else {
		ttl, err = r.ttlAt(ctx, userKey, readTS)
	}
	if err != nil {
		return false, err
	}
	if ttl == nil {
		return false, nil
	}
	return !ttl.After(redisExpiryInstant(ctx)), nil
}

type redisExpiryInstantKey struct{}

// EVAL checks every logical key against one wall-clock instant per attempt.
// Its MVCC timestamp independently fixes which persisted versions can be read.
func redisExpiryInstant(ctx context.Context) time.Time {
	if instant, ok := ctx.Value(redisExpiryInstantKey{}).(time.Time); ok {
		return instant
	}
	return time.Now()
}

func ttlMilliseconds(ttl *time.Time, now time.Time) int64 {
	if ttl == nil {
		return -1
	}
	remaining := ttl.Sub(now)
	if remaining <= 0 {
		return -2
	}
	return remaining.Milliseconds()
}

func sortZSetEntries(entries []redisZSetEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Score != entries[j].Score {
			return entries[i].Score < entries[j].Score
		}
		return entries[i].Member < entries[j].Member
	})
}

func zsetEntriesToMap(entries []redisZSetEntry) map[string]float64 {
	out := make(map[string]float64, len(entries))
	for _, entry := range entries {
		out[entry.Member] = entry.Score
	}
	return out
}

func zsetMapToEntries(in map[string]float64) []redisZSetEntry {
	out := make([]redisZSetEntry, 0, len(in))
	for member, score := range in {
		out = append(out, redisZSetEntry{Member: member, Score: score})
	}
	sortZSetEntries(out)
	return out
}

func parseRedisStreamID(raw string) (redisStreamID, error) {
	sep := strings.IndexByte(raw, '-')
	if sep <= 0 || sep >= len(raw)-1 || strings.IndexByte(raw[sep+1:], '-') >= 0 {
		return redisStreamID{}, errors.WithStack(errors.Newf("invalid stream id %q", raw))
	}
	ms, err := strconv.ParseUint(raw[:sep], 10, 64)
	if err != nil {
		return redisStreamID{}, errors.WithStack(err)
	}
	seq, err := strconv.ParseUint(raw[sep+1:], 10, 64)
	if err != nil {
		return redisStreamID{}, errors.WithStack(err)
	}
	return redisStreamID{ms: ms, seq: seq}, nil
}

func compareRedisStreamID(left, right string) int {
	lid, lok := tryParseRedisStreamID(left)
	rid, rok := tryParseRedisStreamID(right)
	return compareParsedRedisStreamID(left, lid, lok, right, rid, rok)
}

func tryParseRedisStreamID(raw string) (redisStreamID, bool) {
	id, err := parseRedisStreamID(raw)
	return id, err == nil
}

func compareParsedRedisStreamID(leftRaw string, left redisStreamID, leftValid bool, rightRaw string, right redisStreamID, rightValid bool) int {
	switch {
	case !leftValid && !rightValid:
		return strings.Compare(leftRaw, rightRaw)
	case !leftValid:
		return -1
	case !rightValid:
		return 1
	case left.ms < right.ms:
		return -1
	case left.ms > right.ms:
		return 1
	case left.seq < right.seq:
		return -1
	case left.seq > right.seq:
		return 1
	default:
		return 0
	}
}

func formatRedisFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}
