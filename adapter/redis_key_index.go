package adapter

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const redisIndexBuildInterval = 10 * time.Second
const redisIndexBuildRetryInterval = time.Minute
const redisIndexBuildTimeout = 2 * time.Minute
const redisIndexBatchKeys = 64

type redisKeyIndexCoverage struct {
	view    kv.RedisKeyIndexView
	through uint64
}

type redisIndexRead struct {
	request  *kv.ReadRequest
	snapshot kv.ReadSnapshot
}

func (r *RedisServer) beginRedisIndexRead(ctx context.Context) (context.Context, redisIndexRead, func(), error) {
	request, ok := kv.ReadRequestFromContext(ctx)
	closeRead := func() {}
	if !ok {
		request = kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
		ctx = request.Context()
		closeRead = request.Close
	}
	if !request.MatchesStore(r.store) {
		return ctx, redisIndexRead{}, closeRead, errors.WithStack(kv.ErrReadSnapshotScope)
	}
	ctx = context.WithValue(ctx, redisExpiryInstantKey{}, redisExpiryInstant(ctx))
	snapshot, err := request.Latest(ctx, "redis key index")
	return ctx, redisIndexRead{request, snapshot}, closeRead, errors.WithStack(err)
}

// WithRedisKeyIndex enables the builder and reads on a serving Redis node.
// The local Pebble store must have the matching write projection enabled.
func WithRedisKeyIndex() RedisServerOption {
	return func(r *RedisServer) { r.redisKeyIndexEnabled = true }
}

func (r *RedisServer) redisIndexView() (kv.RedisKeyIndexView, bool) {
	if !r.redisKeyIndexEnabled {
		return kv.RedisKeyIndexView{}, false
	}
	st, ok := r.store.(interface {
		RedisKeyIndexView() (kv.RedisKeyIndexView, bool)
	})
	if !ok {
		return kv.RedisKeyIndexView{}, false
	}
	return st.RedisKeyIndexView()
}

func (r *RedisServer) coveredRedisIndex() *redisKeyIndexCoverage {
	coverage := r.redisIndexCoverage.Load()
	if coverage == nil {
		return nil
	}
	current, ok := r.redisIndexView()
	if !ok || current != coverage.view {
		return nil
	}
	return coverage
}

func (r *RedisServer) runRedisKeyIndexBuilder(ctx context.Context) {
	timer := time.NewTimer(redisIndexBuildInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		view, ok := r.redisIndexView()
		if !ok || r.coveredRedisIndex() != nil {
			timer.Reset(redisIndexBuildInterval)
			continue
		}
		buildCtx, cancel := context.WithTimeout(ctx, redisIndexBuildTimeout)
		err := r.buildRedisKeyIndex(buildCtx, view)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "Redis key index build deferred", "error", err)
			timer.Reset(redisIndexBuildRetryInterval)
			continue
		}
		timer.Reset(redisIndexBuildInterval)
	}
}

func (r *RedisServer) buildRedisKeyIndex(ctx context.Context, view kv.RedisKeyIndexView) error {
	var through uint64
	var indexedCount int
	if err := withRedisRequestOwnership(ctx, r.requestAdmission, func(owned context.Context) error {
		var err error
		through, indexedCount, err = r.backfillAndVerifyRedisKeyIndex(owned, view)
		return err
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if current, ok := r.redisIndexView(); !ok || current != view {
		return errors.WithStack(store.ErrRedisKeyIndexViewChanged)
	}
	r.redisIndexCoverage.Store(&redisKeyIndexCoverage{view: view, through: through})
	slog.InfoContext(ctx, "Redis key index ready", "keys", indexedCount)
	return nil
}

func (r *RedisServer) backfillAndVerifyRedisKeyIndex(ctx context.Context, view kv.RedisKeyIndexView) (through uint64, indexedCount int, err error) {
	ctx, read, closeRead, err := r.beginRedisIndexRead(ctx)
	defer closeRead()
	if err != nil {
		return 0, 0, errors.WithStack(err)
	}
	legacy, err := r.localKeysPatternAt(ctx, read.request, read.snapshot, []byte("*"))
	if err != nil {
		return 0, 0, err
	}
	for batch := range slices.Chunk(legacy, redisIndexBatchKeys) {
		if err := view.Index.Backfill(ctx, batch); err != nil {
			return 0, 0, errors.Wrap(err, "backfill Redis key candidates")
		}
	}
	if err := view.Index.BackfillPrepared(ctx, redisIndexBatchKeys); err != nil {
		return 0, 0, errors.Wrap(err, "backfill prepared Redis key candidates")
	}
	indexedCount, err = r.verifyRedisKeyIndex(ctx, view, legacy, read)
	return read.snapshot.Timestamp(), indexedCount, err
}

func (r *RedisServer) verifyRedisKeyIndex(ctx context.Context, view kv.RedisKeyIndexView, legacy [][]byte, read redisIndexRead) (int, error) {
	legacy, err := r.filterVisibleKeysAt(ctx, legacy, read.snapshot.Timestamp())
	if err != nil {
		return 0, err
	}
	slices.SortFunc(legacy, bytes.Compare)
	indexed, err := r.allIndexedRedisKeys(ctx, view, []byte("*"), read)
	if err != nil {
		return 0, err
	}
	if !slices.EqualFunc(legacy, indexed, bytes.Equal) {
		return 0, errors.WithStack(errors.Newf("Redis key index differs from legacy enumeration: legacy=%d indexed=%d", len(legacy), len(indexed)))
	}
	return len(indexed), nil
}

func redisIndexBounds(pattern []byte) (start, end []byte) {
	if !bytes.ContainsRune(pattern, '*') {
		return pattern, append(bytes.Clone(pattern), 0)
	}
	return patternScanBounds(pattern)
}

func (r *RedisServer) indexedRedisKeyPage(ctx context.Context, view kv.RedisKeyIndexView, pattern, start, end []byte, limit int, read redisIndexRead) ([][]byte, []byte, error) {
	candidates, err := view.Index.Scan(ctx, start, end, limit)
	if err != nil {
		return nil, nil, errors.Wrap(err, "scan Redis key candidates")
	}
	var next []byte
	if len(candidates) == limit {
		next = append(bytes.Clone(candidates[len(candidates)-1]), 0)
		// End is exclusive. The immediate successor can be the end.
		if end != nil && bytes.Compare(next, end) >= 0 {
			next = nil
		}
	}
	matched := candidates[:0]
	for _, name := range candidates {
		if matchesAsteriskPattern(pattern, name) {
			matched = append(matched, name)
		}
	}
	visible, err := r.filterRedisIndexCandidates(ctx, matched, read)
	return visible, next, err
}

func (r *RedisServer) filterRedisIndexCandidates(ctx context.Context, keys [][]byte, read redisIndexRead) ([][]byte, error) {
	visible := make([][]byte, 0, len(keys))
	for _, key := range keys {
		typ, err := r.keyTypeAt(ctx, key, read.snapshot.Timestamp())
		if err != nil {
			return nil, err
		}
		if typ == redisTypeNone {
			continue
		}
		present, err := r.redisIndexHasEnumerableEncoding(ctx, key, typ, read)
		if err != nil {
			return nil, err
		}
		if present {
			visible = append(visible, key)
		}
	}
	return visible, nil
}

// The legacy wildcard scan discovers collection names through element keys
// or a legacy blob. Meta and delta rows alone do not enumerate a name.
func (r *RedisServer) redisIndexHasEnumerableEncoding(ctx context.Context, key []byte, typ redisValueType, read redisIndexRead) (bool, error) {
	switch typ {
	case redisTypeString, redisTypeStream:
		return true, nil
	case redisTypeList:
		return redisIndexListHasItem(ctx, key, read)
	case redisTypeHash:
		return redisIndexHasBlobOrElement(ctx, redisHashKey(key), store.HashFieldScanPrefix(key), read)
	case redisTypeSet:
		return redisIndexHasBlobOrElement(ctx, redisSetKey(key), store.SetMemberScanPrefix(key), read)
	case redisTypeZSet:
		present, err := redisIndexHasBlobOrElement(ctx, redisZSetKey(key), store.ZSetMemberScanPrefix(key), read)
		if present || err != nil {
			return present, err
		}
		return redisIndexHasPrefix(ctx, store.ZSetScoreScanPrefix(key), read)
	case redisTypeNone:
		return false, nil
	}
	return false, nil
}

func redisIndexHasBlobOrElement(ctx context.Context, blob, elements []byte, read redisIndexRead) (bool, error) {
	present, err := redisIndexHasPrefix(ctx, elements, read)
	if present || err != nil {
		return present, err
	}
	present, err = read.request.Exists(ctx, read.snapshot, blob)
	return present, errors.WithStack(err)
}

func redisIndexHasPrefix(ctx context.Context, start []byte, read redisIndexRead) (bool, error) {
	keys, err := read.request.ScanKeys(ctx, read.snapshot, start, store.PrefixScanEnd(start), 1)
	return len(keys) != 0, errors.WithStack(err)
}

func redisIndexListHasItem(ctx context.Context, key []byte, read redisIndexRead) (bool, error) {
	start := store.ListItemKey(key, math.MinInt64)
	end := append(store.ListItemKey(key, math.MaxInt64), 0)
	for bytes.Compare(start, end) < 0 {
		keys, err := read.request.ScanKeys(ctx, read.snapshot, start, end, redisIndexBatchKeys)
		if err != nil {
			return false, errors.WithStack(err)
		}
		for _, row := range keys {
			if name := store.ExtractListUserKey(row); name != nil && bytes.Equal(name, key) {
				return true, nil
			}
		}
		if len(keys) < redisIndexBatchKeys {
			return false, nil
		}
		start = append(bytes.Clone(keys[len(keys)-1]), 0)
	}
	return false, nil
}

func (r *RedisServer) allIndexedRedisKeys(ctx context.Context, view kv.RedisKeyIndexView, pattern []byte, read redisIndexRead) ([][]byte, error) {
	start, end := redisIndexBounds(pattern)
	var keys [][]byte
	for {
		page, next, err := r.indexedRedisKeyPage(ctx, view, pattern, start, end, redisKeysScanPageSize, read)
		if err != nil {
			return nil, err
		}
		keys = append(keys, page...)
		if next == nil {
			return keys, nil
		}
		start = next
	}
}

func (r *RedisServer) keysWithIndex(ctx context.Context, pattern []byte) ([][]byte, error) {
	coverage := r.coveredRedisIndex()
	if coverage == nil || !bytes.ContainsRune(pattern, '*') {
		return r.visibleKeys(pattern, ctx)
	}
	ctx, read, closeRead, err := r.beginRedisIndexRead(ctx)
	defer closeRead()
	if err != nil {
		return nil, err
	}
	if read.snapshot.Timestamp() < coverage.through {
		return r.visibleKeys(pattern, ctx)
	}
	keys, err := r.allIndexedRedisKeys(ctx, coverage.view, pattern, read)
	if errors.Is(err, store.ErrRedisKeyIndexViewChanged) || r.coveredRedisIndex() != coverage {
		return r.visibleKeys(pattern, ctx)
	}
	return keys, err
}
