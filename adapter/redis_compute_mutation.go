package adapter

import (
	"bytes"
	"context"
	"time"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
)

// Only a canonical string and its matching index can enter this layout.
// Never accept an alternative target or a raw operation from compute.
func validComputeDecision(d *pb.ComputeDecision) bool {
	if d == nil || len(d.ProtoReflect().GetUnknown()) != 0 || d.ValidBeforeMillis < 0 {
		return false
	}
	empty := emptyComputeRecord(d)
	switch d.Kind {
	case pb.ComputeDecision_KEEP:
		return empty && d.ValidBeforeMillis == 0
	case pb.ComputeDecision_ERASE:
		return empty
	case pb.ComputeDecision_REPLACE:
		return validComputeReplacement(d)
	case pb.ComputeDecision_UNSPECIFIED:
		return false
	default:
		return false
	}
}

func emptyComputeRecord(d *pb.ComputeDecision) bool {
	return len(d.Record) == 0 && len(d.ExpiryIndex) == 0
}

func validComputeReplacement(d *pb.ComputeDecision) bool {
	value, ttl, err := decodeRedisStr(d.Record)
	if err != nil || len(value) > ComputeMaxValueBytes || !bytes.Equal(encodeRedisStr(value, ttl), d.Record) {
		return false
	}
	if ttl == nil {
		return len(d.ExpiryIndex) == 0
	}
	return d.ValidBeforeMillis > 0 && d.ValidBeforeMillis <= ttl.UnixMilli() && bytes.Equal(encodeRedisTTL(*ttl), d.ExpiryIndex)
}

func redisComputeMutation(key []byte, d *pb.ComputeDecision) kv.TimedMutation {
	change := kv.TimedMutation{ReadKeys: redisTxnReadFencePointKeys(key), Elems: redisTxnWideCollectionFenceElems(key)}
	if d.ValidBeforeMillis > 0 {
		change.ValidBefore = time.UnixMilli(d.ValidBeforeMillis)
	}
	for _, span := range redisTxnReadFenceRanges(key) {
		change.ReadRanges = append(change.ReadRanges, kv.ReadFenceRange{Start: span.start, End: span.end})
	}
	record := &kv.Elem[kv.OP]{Op: kv.Del, Key: redisStrKey(key)}
	expiry := &kv.Elem[kv.OP]{Op: kv.Del, Key: redisTTLKey(key)}
	if d.Kind == pb.ComputeDecision_REPLACE {
		record.Op, record.Value = kv.Put, d.Record
		if len(d.ExpiryIndex) != 0 {
			expiry.Op, expiry.Value = kv.Put, d.ExpiryIndex
		}
	}
	change.Elems = append(change.Elems, record, expiry,
		&kv.Elem[kv.OP]{Op: kv.Del, Key: key},
		&kv.Elem[kv.OP]{Op: kv.Del, Key: redisHLLKey(key)})
	return change
}

// The first probes cover the string family. Any subsequent hit, even on
// already expired metadata, requires retiring the collection representation.
func hasCollectionRows(plan *pb.ComputeReadRequest, reply *pb.ComputeReadResponse) bool {
	for i, result := range reply.Results {
		if !result.Found {
			continue
		}
		k := plan.Probes[i].Key
		owner := plan.Owner
		if !bytes.Equal(k, owner) && !bytes.Equal(k, redisTTLKey(owner)) && !bytes.Equal(k, redisStrKey(owner)) && !bytes.Equal(k, redisHLLKey(owner)) {
			return true
		}
	}
	return false
}

const (
	maxComputeCollectionRows = 1024
	maxComputeCleanupBytes   = 512 << 10
)

type collectionCleanup struct {
	change      *kv.TimedMutation
	rows, bytes int
}

func (c *collectionCleanup) remove(key []byte) error {
	c.rows++
	c.bytes += len(key)
	if c.rows > maxComputeCollectionRows || c.bytes > maxComputeCleanupBytes {
		return errComputeLimit
	}
	c.change.Elems = append(c.change.Elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: key})
	return nil
}

func (s computeSnapshot) clearCollection(ctx context.Context, key []byte, change *kv.TimedMutation) error {
	for _, meta := range [][]byte{store.ListMetaKey(key), store.HashMetaKey(key), store.SetMetaKey(key), store.ZSetMetaKey(key), store.StreamMetaKey(key),
		redisHashKey(key), redisSetKey(key), redisZSetKey(key), redisStreamKey(key)} {
		change.Elems = append(change.Elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: meta})
	}
	cleanup := &collectionCleanup{change: change}
	for _, span := range change.ReadRanges {
		if err := s.clearCollectionRows(ctx, key, span, cleanup); err != nil {
			return err
		}
	}
	return nil
}

func (s computeSnapshot) clearCollectionRows(ctx context.Context, key []byte, span kv.ReadFenceRange, cleanup *collectionCleanup) error {
	const pageSize = 128
	start := span.Start
	for {
		rows, err := s.deltaRows(ctx, start, span.End, pageSize)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row == nil || !bytes.HasPrefix(row.Key, span.Start) || !validCleanupLayout(key, span.Start, row) {
				return kv.ErrReadSnapshotScope
			}
			if !collectionRowOwned(key, span.Start, row) {
				continue
			}
			if err := cleanup.remove(row.Key); err != nil {
				return err
			}
		}
		if len(rows) < pageSize {
			return nil
		}
		start = append(bytes.Clone(rows[len(rows)-1].Key), 0)
	}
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
	case store.IsZSetScoreKey(prefix):
		_, _, ok := store.ExtractZSetScoreAndMember(row.Key, key)
		return ok
	case store.IsStreamEntryKey(prefix):
		return len(row.Key) == len(prefix)+store.StreamIDBytes
	default:
		return true
	}
}

func validCleanupDelta(owner, actual, raw []byte, decode func([]byte) (int64, error)) bool {
	_, err := decode(raw)
	return err == nil && bytes.Equal(actual, owner)
}

// Only the item and old metadata delta prefixes overlap other owners.
// All other collection scans use a length-prefixed logical key.
func collectionRowOwned(key, prefix []byte, row *store.KVPair) bool {
	if isLegacyListMetaDeltaPrefix(prefix) {
		return legacyListDeltaPairForUserKey(row, key)
	}
	if store.IsListItemKey(prefix) {
		_, ok := store.ExtractListItemSeq(row.Key, key)
		return ok
	}
	return true
}
