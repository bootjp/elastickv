package adapter

import (
	"bytes"
	"context"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RedisComputeCommand handles one authenticated RESP2 command. No local
// RedisServer, storage handle or peer connection is required on this host.
func RedisComputeCommand(ctx context.Context, client pb.ComputeReadClient, args [][]byte) []byte {
	if len(args) == 0 || !bytes.EqualFold(args[0], []byte(cmdGet)) {
		return redcon.AppendError(nil, "ERR only GET is supported on this endpoint")
	}
	if len(args) != redisCommandKeyArgCount {
		return redcon.AppendError(nil, "ERR wrong number of arguments for 'get' command")
	}
	key := args[1]
	if len(key) > ComputeMaxKeyBytes {
		return redcon.AppendError(nil, "ERR key too long")
	}
	ctx, cancel := context.WithTimeout(ctx, ComputeTimeout)
	defer cancel()
	plan := redisGetPlan(key)
	reply, err := client.Project(ctx, plan)
	if err != nil {
		return computeErrorReply(err)
	}
	data, ok := validateProjection(plan, reply)
	if !ok {
		return redcon.AppendError(nil, "ERR incompatible storage response")
	}
	ctx = context.WithValue(ctx, redisExpiryInstantKey{}, time.UnixMilli(reply.UnixMillis))
	return data.getReply(ctx, key)
}

func computeErrorReply(err error) []byte {
	code := status.Code(err)
	if code == codes.Unimplemented || code == codes.FailedPrecondition {
		return redcon.AppendError(nil, "ERR incompatible storage endpoint")
	}
	if code == codes.PermissionDenied || code == codes.Unauthenticated {
		return redcon.AppendError(nil, "NOPERM key outside compute grant")
	}
	if code == codes.OutOfRange {
		return redcon.AppendError(nil, "ERR storage read limit exceeded")
	}
	return redcon.AppendError(nil, "TRYAGAIN storage read unavailable")
}

type redisProjection map[string]*pb.ComputeResult

// Reject a partial or mismatched record set before interpreting absence.
func validateProjection(plan *pb.ComputeReadRequest, reply *pb.ComputeReadResponse) (redisProjection, bool) {
	if reply.GetVersion() != plan.Version || reply.GetUnixMillis() <= 0 || len(reply.Results) > len(plan.Probes) {
		return nil, false
	}
	data := make(redisProjection, len(reply.Results))
	var hit bool
	for i, probe := range plan.Probes {
		if i >= len(reply.Results) {
			return nil, false
		}
		result := reply.Results[i]
		if !validComputeResult(probe, result, hit) {
			return nil, false
		}
		data[string(probe.Key)] = result
		hit = result.Found
		if probe.StopOnHit && hit {
			return data, i+1 == len(reply.Results)
		}
	}
	return data, true
}

func validComputeResult(probe *pb.ComputeProbe, result *pb.ComputeResult, previousHit bool) bool {
	if result == nil {
		return false
	}
	if !result.Found {
		return len(result.Values) == 0
	}
	if probe.SkipAfterHit && previousHit {
		return false
	}
	return validProjectionHit(probe.Kind, len(result.Values))
}

func validProjectionHit(kind pb.ComputeProbe_Kind, count int) bool {
	switch kind {
	case pb.ComputeProbe_VALUE:
		return count == 1
	case pb.ComputeProbe_EXISTS, pb.ComputeProbe_PREFIX_EXISTS:
		return count == 0
	case pb.ComputeProbe_PREFIX_VALUES:
		return count > 0 && count <= store.MaxDeltaScanLimit
	case pb.ComputeProbe_UNSPECIFIED:
		return false
	default:
		return false
	}
}

func (p redisProjection) has(key []byte) bool { return p[string(key)].GetFound() }

func (p redisProjection) lookup(key []byte) ([]byte, error) {
	result := p[string(key)]
	if !result.GetFound() {
		return nil, store.ErrKeyNotFound
	}
	if len(result.Values) != 1 {
		return nil, errors.New("invalid projection point")
	}
	return result.Values[0], nil
}

func (p redisProjection) getReply(ctx context.Context, key []byte) []byte {
	v, _, err := readRedisStringWith(ctx, key, p.lookup)
	if err == nil {
		return redcon.AppendBulk(nil, v)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return computeErrorReply(err)
	}
	// Expired strings and HLLs classify as a string or none in the local
	// GET fallback. Neither can produce a collection WRONGTYPE.
	if p.has(redisStrKey(key)) || p.has(key) || p.has(redisHLLKey(key)) {
		return redcon.AppendNull(nil)
	}
	live, _, err := p.liveCollection(key, redisExpiryInstant(ctx))
	if err != nil {
		return computeErrorReply(err)
	}
	if live {
		return redcon.AppendError(nil, wrongTypeMessage)
	}
	return redcon.AppendNull(nil)
}

type redisWideLayout struct {
	meta, member, deltas func([]byte) []byte
	length, delta        func([]byte) (int64, error)
	expiry               func([]byte) (uint64, error)
}

var redisGetWideLayouts = [...]redisWideLayout{
	{store.HashMetaKey, store.HashFieldScanPrefix, store.HashMetaDeltaScanPrefix, hashMetaLen, hashMetaLenDelta, hashMetaExpireAt},
	{store.SetMetaKey, store.SetMemberScanPrefix, store.SetMetaDeltaScanPrefix, setMetaLen, setMetaLenDelta, setMetaExpireAt},
	{store.ZSetMetaKey, store.ZSetMemberScanPrefix, store.ZSetMetaDeltaScanPrefix, zsetMetaLen, zsetMetaLenDelta, zsetMetaExpireAt},
}

func (p redisProjection) wideExists(key []byte, layout redisWideLayout) (bool, error) {
	if p.has(layout.member(key)) {
		return true, nil
	}
	var length int64
	if meta := p[string(layout.meta(key))]; meta.GetFound() {
		n, err := layout.length(meta.Values[0])
		if err != nil {
			return false, err
		}
		length = n
	}
	for _, row := range p[string(layout.deltas(key))].GetValues() {
		n, err := layout.delta(row)
		if err != nil {
			return false, err
		}
		length += n
	}
	return length > 0, nil
}

func (p redisProjection) nonListExists(key []byte) (bool, error) {
	for _, layout := range redisGetWideLayouts {
		if found, err := p.wideExists(key, layout); err != nil || found {
			return found, err
		}
	}
	return p.has(redisHashKey(key)) || p.has(redisSetKey(key)) || p.has(redisZSetKey(key)) ||
		p.has(store.StreamMetaKey(key)) || p.has(redisStreamKey(key)), nil
}

func (p redisProjection) liveCollection(key []byte, now time.Time) (bool, *time.Time, error) {
	list := p.has(store.ListMetaKey(key)) || p.has(store.ListMetaDeltaScanPrefix(key)) ||
		p.has(store.LegacyListMetaDeltaScanPrefix(key))
	if !list {
		if exists, err := p.nonListExists(key); err != nil || !exists {
			return false, nil, err
		}
	}
	ttl, inline, err := p.inlineExpiry(key, list)
	if err == nil && !inline {
		ttl, err = readLegacyTTLWith(key, p.lookup)
	}
	if err != nil {
		return false, nil, err
	}
	return ttl == nil || ttl.After(now), ttl, nil
}

// Keep the combined server's list-specific TTL rule and metadata precedence.
func (p redisProjection) inlineExpiry(key []byte, list bool) (*time.Time, bool, error) {
	if meta := p[string(store.ListMetaKey(key))]; meta.GetFound() {
		return decodeListInlineTTL(meta.Values[0])
	}
	if list {
		return nil, false, nil
	}
	for _, layout := range redisGetWideLayouts {
		if meta := p[string(layout.meta(key))]; meta.GetFound() {
			ttl, found, err := decodeSimpleInlineTTL(meta.Values[0], layout.expiry)
			if err != nil || found {
				return ttl, found, err
			}
		}
	}
	if meta := p[string(store.StreamMetaKey(key))]; meta.GetFound() {
		return decodeStreamInlineTTL(meta.Values[0])
	}
	return nil, false, nil
}
