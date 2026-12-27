package adapter

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// A list or other earlier type hit can end the plan before a second
// representation is probed. Validate every anchor before retiring it.
// Use projected values directly and fetch only unprobed or presence-only
// anchors, with the same pin and cumulative byte budget.
func (s computeSnapshot) clearCollectionAnchors(ctx context.Context, key []byte, points redisProjection, cleanup *collectionCleanup) error {
	for _, anchor := range []struct {
		key   []byte
		valid func([]byte) bool
	}{
		{store.ListMetaKey(key), validStoredValue(store.UnmarshalListMeta)},
		{store.HashMetaKey(key), validStoredValue(store.UnmarshalHashMeta)},
		{store.SetMetaKey(key), validStoredValue(store.UnmarshalSetMeta)},
		{store.ZSetMetaKey(key), validStoredValue(store.UnmarshalZSetMeta)},
		{store.StreamMetaKey(key), validStoredValue(store.UnmarshalStreamMeta)},
		{redisHashKey(key), validStoredValue(unmarshalHashValue)},
		{redisSetKey(key), validStoredValue(unmarshalSetValue)},
		{redisZSetKey(key), validStoredValue(unmarshalZSetValue)},
		{redisStreamKey(key), validStreamBlob},
	} {
		raw, err := s.collectionAnchor(ctx, points, anchor.key)
		if errors.Is(err, store.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if !anchor.valid(raw) {
			return kv.ErrReadSnapshotScope
		}
		if err := cleanup.remove(anchor.key); err != nil {
			return err
		}
	}
	return nil
}

func (s computeSnapshot) collectionAnchor(ctx context.Context, points redisProjection, key []byte) ([]byte, error) {
	if result := points[string(key)]; result != nil {
		if !result.Found {
			return nil, store.ErrKeyNotFound
		}
		if len(result.Values) == 1 {
			return result.Values[0], nil
		}
	}
	raw, err := s.request.GetWithFence(ctx, s.timed.ReadSnapshot(), key, 0, s.version)
	return raw, errors.WithStack(err)
}

func validStoredValue[T any](decode func([]byte) (T, error)) func([]byte) bool {
	return func(raw []byte) bool { _, err := decode(raw); return err == nil }
}

// A presence probe can short-circuit before it reaches a damaged delta.
// Check fixed suffixes and the deltas we retire even when the read plan
// needed only the first live member.
func validCleanupLayout(key, prefix []byte, row *store.KVPair) bool {
	switch {
	case store.IsListClaimKey(prefix):
		return bytes.Equal(store.ExtractListUserKeyFromClaim(row.Key), key)
	case bytes.HasPrefix(prefix, []byte(store.ListMetaDeltaPrefix)):
		return bytes.Equal(store.ExtractListUserKeyFromDelta(row.Key), key) && store.IsListMetaDeltaValue(row.Value)
	case store.IsHashMetaDeltaKey(prefix):
		return validCleanupDelta(key, store.ExtractHashUserKeyFromDelta(row.Key), row.Value, hashMetaLenDelta)
	case store.IsSetMetaDeltaKey(prefix):
		return validCleanupDelta(key, store.ExtractSetUserKeyFromDelta(row.Key), row.Value, setMetaLenDelta)
	case store.IsZSetMetaDeltaKey(prefix):
		return validCleanupDelta(key, store.ExtractZSetUserKeyFromDelta(row.Key), row.Value, zsetMetaLenDelta)
	default:
		return validCleanupMember(key, prefix, row)
	}
}

func validCleanupMember(key, prefix []byte, row *store.KVPair) bool {
	switch {
	case store.IsZSetMemberKey(prefix):
		_, err := store.UnmarshalZSetScore(row.Value)
		return err == nil
	case store.IsZSetScoreKey(prefix):
		_, _, ok := store.ExtractZSetScoreAndMember(row.Key, key)
		return ok
	case store.IsStreamEntryKey(prefix):
		return validCleanupStreamEntry(prefix, row)
	default:
		return true
	}
}

func validCleanupDelta(owner, actual, raw []byte, decode func([]byte) (int64, error)) bool {
	_, err := decode(raw)
	return err == nil && bytes.Equal(actual, owner)
}

func validCleanupStreamEntry(prefix []byte, row *store.KVPair) bool {
	if len(row.Key) != len(prefix)+store.StreamIDBytes {
		return false
	}
	entry, err := unmarshalStreamEntry(row.Value)
	if err != nil || !entry.parsedIDValid {
		return false
	}
	id := entry.parsedID
	return bytes.Equal(row.Key[len(prefix):], store.EncodeStreamID(id.ms, id.seq))
}

func validStreamBlob(raw []byte) bool {
	if len(raw) == 0 {
		return true
	}
	body, ok := bytes.CutPrefix(raw, storedRedisStreamProtoPrefix)
	return ok && proto.Unmarshal(body, &pb.RedisStreamValue{}) == nil
}
