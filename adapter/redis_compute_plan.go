package adapter

import (
	"bytes"
	"regexp"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

const (
	computeLayoutVersion   = 1
	ComputeMaxKeyBytes     = 4 << 10
	ComputeMaxCommandBytes = 128
	ComputeMaxValueBytes   = 64 << 10
	ComputeMaxRequestBytes = 128 << 10
	ComputeMaxReplyBytes   = 4 << 20
	ComputeTimeout         = 5 * time.Second
)

// One identity owns the full namespace, including legacy bare strings.
// Exclude all internal prefixes and the ambiguous d| list metadata shape.
var computePrefix = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}:$")

type ComputeReadPolicy struct {
	prefix []byte
}

func NewComputeReadPolicy(prefix string) (ComputeReadPolicy, error) {
	if !computePrefix.MatchString(prefix) {
		return ComputeReadPolicy{}, errors.New("compute requires a reserved Redis prefix such as cache:")
	}
	return ComputeReadPolicy{prefix: []byte(prefix)}, nil
}

// Compare the entire versioned layout, including probe kinds, order and
// early exits, before issuing a read. A logical owner alone grants no access
// to caller-selected physical keys.
func (p ComputeReadPolicy) authorize(req *pb.ComputeReadRequest) error {
	return p.authorizeLayout(req, redisGetPlan)
}

func (p ComputeReadPolicy) authorizeLayout(req *pb.ComputeReadRequest, layout func([]byte) *pb.ComputeReadRequest) error {
	if req.GetVersion() != computeLayoutVersion {
		return grpcStatusError(codes.FailedPrecondition, "unsupported compute layout")
	}
	key := req.GetOwner()
	if len(p.prefix) == 0 || len(key) > ComputeMaxKeyBytes || !bytes.HasPrefix(key, p.prefix) ||
		!proto.Equal(req, layout(key)) {
		return grpcStatusError(codes.PermissionDenied, "read outside compute grant")
	}
	return nil
}

// The authorized plan reads the TTL first. Only the bare point depends
// exclusively on it. Skip that value when it cannot be live, but continue
// type probes since a collection can have its own inline expiry.
func skipRedisGetProbe(owner []byte, probe *pb.ComputeProbe, reply *pb.ComputeReadResponse) bool {
	results := reply.Results
	if len(results) == 0 {
		return false
	}
	if probe.SkipAfterHit {
		return results[len(results)-1].Found
	}
	if !bytes.Equal(probe.Key, owner) || len(results[0].Values) != 1 {
		return false
	}
	ttl, err := decodeRedisTTL(results[0].Values[0])
	return err == nil && !ttl.After(time.UnixMilli(reply.UnixMillis))
}

// redisGetPlan is the physical layout shared by the caller and the storage
// allowlist. Only compute interprets these records as a Redis reply.
func redisGetPlan(key []byte) *pb.ComputeReadRequest {
	return redisProjectionPlan(key, pb.ComputeProbe_EXISTS)
}

// The HLL record carries an inline deadline needed to evaluate write conditions.
func redisWritePlan(key []byte) *pb.ComputeReadRequest {
	return redisProjectionPlan(key, pb.ComputeProbe_VALUE)
}

func redisProjectionPlan(key []byte, hll pb.ComputeProbe_Kind) *pb.ComputeReadRequest {
	probes := []*pb.ComputeProbe{
		{Kind: pb.ComputeProbe_VALUE, Key: redisTTLKey(key)},
		{Kind: pb.ComputeProbe_VALUE, Key: redisStrKey(key), StopOnHit: true},
		{Kind: pb.ComputeProbe_VALUE, Key: key, StopOnHit: true},
		{Kind: hll, Key: redisHLLKey(key), StopOnHit: true},
		// A list hit completes type detection. Its expiry is in the base
		// metadata or the TTL point already read above.
		{Kind: pb.ComputeProbe_VALUE, Key: store.ListMetaKey(key), StopOnHit: true},
		{Kind: pb.ComputeProbe_PREFIX_EXISTS, Key: store.ListMetaDeltaScanPrefix(key), StopOnHit: true},
		{Kind: pb.ComputeProbe_PREFIX_EXISTS, Key: store.LegacyListMetaDeltaScanPrefix(key), StopOnHit: true},
	}
	for _, layout := range redisGetWideLayouts {
		probes = append(probes,
			&pb.ComputeProbe{Kind: pb.ComputeProbe_VALUE, Key: layout.meta(key)},
			&pb.ComputeProbe{Kind: pb.ComputeProbe_PREFIX_EXISTS, Key: layout.member(key)},
			&pb.ComputeProbe{Kind: pb.ComputeProbe_PREFIX_VALUES, Key: layout.deltas(key), SkipAfterHit: true},
		)
	}
	probes = append(probes, &pb.ComputeProbe{Kind: pb.ComputeProbe_VALUE, Key: store.StreamMetaKey(key)})
	for _, blob := range [][]byte{redisHashKey(key), redisSetKey(key), redisZSetKey(key), redisStreamKey(key)} {
		probes = append(probes, &pb.ComputeProbe{Kind: pb.ComputeProbe_EXISTS, Key: blob})
	}
	return &pb.ComputeReadRequest{Version: computeLayoutVersion, Owner: key, Probes: probes}
}
