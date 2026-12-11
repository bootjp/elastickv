package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// RedisKeyIndexPrefix is internal transaction metadata in the logical keyspace.
// It is invisible to public scans and survives Redis prefix deletion.
const RedisKeyIndexPrefix = "!txn|meta|redis-key-index/"
const redisIndexCandidateTS = 1
const redisIndexIntentPrefix = "!txn|int|"

var ErrRedisKeyIndexViewChanged = errors.New("redis key index view changed")
var ErrRedisKeyIndexApply = errors.New("stage Redis key index with data")

// WithRedisKeyIndex maintains a replica-local projection in each data batch.
func WithRedisKeyIndex() PebbleStoreOption {
	return func(s *pebbleStore) { s.redisKeyIndex = true }
}

func RedisKeyIndexKey(userKey []byte) []byte {
	return append([]byte(RedisKeyIndexPrefix), userKey...)
}

// RedisKeyIndexView binds candidate reads to one incarnation of a Pebble store.
type RedisKeyIndexView struct {
	store *pebbleStore
	db    *pebble.DB
}

func (s *pebbleStore) RedisKeyIndexView() (RedisKeyIndexView, bool) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return RedisKeyIndexView{s, s.db}, s.redisKeyIndex && s.db != nil && !s.redisIndexTooLarge.Load()
}

// Backfill adds candidates discovered through an already fenced legacy scan.
// It changes only the local projection. A new read view audits its own copy.
func (v RedisKeyIndexView) Backfill(ctx context.Context, keys [][]byte) error {
	s := v.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db == nil || s.db != v.db || s.redisIndexTooLarge.Load() {
		return errors.WithStack(ErrRedisKeyIndexViewChanged)
	}
	batch := s.db.NewIndexedBatch()
	defer batch.Close()
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := s.stageRedisIndexCandidate(batch, batch, key, true); err != nil {
			return err
		}
	}
	return errors.WithStack(batch.Commit(pebble.NoSync))
}

// BackfillPrepared covers intents that were already present when the new
// binary started tracking mutations. An intent that disappears during this
// pass has either committed with its candidate or aborted.
func (v RedisKeyIndexView) BackfillPrepared(ctx context.Context, limit int) error {
	start := []byte(redisIndexIntentPrefix)
	end := keyUpperBound(start)
	for bytes.Compare(start, end) < 0 {
		keys, err := v.store.ScanKeysAt(ctx, start, end, limit, ^uint64(0))
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			break
		}
		start = append(bytes.Clone(keys[len(keys)-1]), 0)
		names := make([][]byte, 0, len(keys))
		for _, key := range keys {
			if name, ok := redisIndexCandidate(key); ok {
				names = append(names, name)
			}
		}
		if err := v.Backfill(ctx, names); err != nil {
			return err
		}
	}
	return nil
}

// Scan returns candidate names in binary order. Candidates may include keys
// prepared or committed after the caller's read timestamp. The caller checks
// data visibility at its own fenced timestamp.
func (v RedisKeyIndexView) Scan(ctx context.Context, start, end []byte, limit int) ([][]byte, error) {
	s := v.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db == nil || s.db != v.db || s.redisIndexTooLarge.Load() {
		return nil, errors.WithStack(ErrRedisKeyIndexViewChanged)
	}
	upper := keyUpperBound([]byte(RedisKeyIndexPrefix))
	if end != nil {
		upper = RedisKeyIndexKey(end)
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	rows, err := s.scanOrderedPageInSnapshot(ctx, snap, RedisKeyIndexKey(start), upper, limit, ^uint64(0), false, true)
	if err != nil {
		return nil, err
	}
	keys := make([][]byte, 0, len(rows))
	for _, row := range rows {
		if name, ok := bytes.CutPrefix(row.Key, []byte(RedisKeyIndexPrefix)); ok {
			keys = append(keys, name)
		}
	}
	return keys, nil
}

// Candidate writes use one fixed MVCC version. The row expresses only that
// a name may exist. It must never participate in data OCC or advertise a
// data timestamp, and its presence does not prove visibility at any timestamp.
func (s *pebbleStore) stageRedisKeyIndex(reader pebble.Reader, batch *pebble.Batch, mutations []*KVPairMutation, gateRegistration bool) error {
	if !s.redisKeyIndex {
		return nil
	}
	var staged map[string]struct{}
	for _, mutation := range mutations {
		if mutation.Op == OpTypeDelete {
			continue
		}
		name, ok := redisIndexCandidate(mutation.Key)
		if !ok {
			continue
		}
		if _, exists := staged[string(name)]; exists {
			continue
		}
		if err := s.stageRedisIndexCandidate(reader, batch, name, gateRegistration); err != nil {
			return errors.WithStack(errors.Mark(err, ErrRedisKeyIndexApply))
		}
		if staged == nil {
			staged = make(map[string]struct{})
		}
		staged[string(name)] = struct{}{}
	}
	return nil
}

func (s *pebbleStore) stageRedisIndexCandidate(reader pebble.Reader, batch *pebble.Batch, name []byte, gateRegistration bool) error {
	if len(name) > maxSnapshotStoredKeySize-len(RedisKeyIndexPrefix) {
		// Keep valid data writes independent of the auxiliary key encoding.
		// Such a database incarnation cannot serve indexed reads.
		s.redisIndexTooLarge.Store(true)
		return nil
	}
	key := s.keys.point(RedisKeyIndexKey(name), redisIndexCandidateTS)
	_, closer, err := reader.Get(key)
	if err == nil {
		return errors.WithStack(closer.Close())
	}
	if !errors.Is(err, pebble.ErrNotFound) {
		return errors.WithStack(err)
	}
	value, state, err := s.encryptForKey(key, nil, 0, gateRegistration)
	if err != nil {
		return err
	}
	return errors.WithStack(batch.Set(key, encodeValue(value, false, 0, state), nil))
}

// Unwrap a prepared intent so a subsequent indexed read can find the name
// and resolve its ordinary data locks even before the secondary is applied.
func redisIndexCandidate(key []byte) ([]byte, bool) {
	key = bytes.TrimPrefix(key, []byte(redisIndexIntentPrefix))
	for _, prefix := range redisIndexPlainPrefixes {
		if name, ok := bytes.CutPrefix(key, []byte(prefix)); ok {
			return name, true
		}
	}
	for _, decode := range redisIndexKeyDecoders {
		if name := decode(key); name != nil {
			return name, true
		}
	}
	for _, prefix := range redisIndexInternalPrefixes {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return nil, false
		}
	}
	return key, true
}

var redisIndexPlainPrefixes = [...]string{
	"!redis|str|", "!redis|hll|", "!redis|hash|", "!redis|set|",
	"!redis|zset|", "!redis|stream|", "!redis|ttl|",
}

var redisIndexKeyDecoders = [...]func([]byte) []byte{
	ExtractListUserKeyFromDelta, ExtractLegacyListUserKeyFromDelta, ExtractListUserKey,
	ExtractHashUserKeyFromDelta, ExtractHashUserKeyFromField, ExtractHashUserKeyFromMeta,
	ExtractSetUserKeyFromDelta, ExtractSetUserKeyFromMember, ExtractSetUserKeyFromMeta,
	ExtractZSetUserKeyFromDelta, ExtractZSetUserKeyFromMember, ExtractZSetUserKeyFromScore, ExtractZSetUserKeyFromMeta,
	ExtractStreamUserKeyFromMeta, ExtractStreamUserKeyFromEntry,
}

var redisIndexInternalPrefixes = [...]string{
	"!redis|", "!lst|", "!txn|", "!ddb|", "!s3|", "!s3route|", "!sqs|", "!fs|",
	migrationStagedKeyPrefix, "!migwrite|", "!migfence|", "!encryption|", "!dist|",
	"!zs|", "!hs|", "!st|", StreamMetaPrefix, StreamEntryPrefix,
}
