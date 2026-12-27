package adapter

import (
	"context"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const maxComputeReads = 32

type computeReadStore interface {
	store.MVCCStore
	ReadFenceRouteVersion() uint64
}

type computeReadServer struct {
	pb.UnimplementedComputeReadServer
	computeAccess
}

type computeAccess struct {
	policy    ComputeReadPolicy
	store     computeReadStore
	coord     kv.Coordinator
	tracker   *kv.ActiveTimestampTracker
	admission RequestAdmission
	slots     chan struct{}
}

// NewComputeReadServer is registered exclusively on the listener authenticated
// for this policy. It has no raw KV, peer or command forwarding methods.
func NewComputeReadServer(policy ComputeReadPolicy, st *kv.ShardStore, coord kv.Coordinator, tracker *kv.ActiveTimestampTracker, admission RequestAdmission) pb.ComputeReadServer {
	return newComputeReadServer(policy, st, coord, tracker, admission)
}

func newComputeReadServer(policy ComputeReadPolicy, st computeReadStore, coord kv.Coordinator, tracker *kv.ActiveTimestampTracker, admission RequestAdmission) *computeReadServer {
	return &computeReadServer{computeAccess: computeAccess{
		policy: policy, store: st, coord: coord, tracker: tracker, admission: admission, slots: make(chan struct{}, maxComputeReads),
	}}
}

func (s *computeReadServer) Project(ctx context.Context, plan *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error) {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return nil, grpcStatusError(codes.ResourceExhausted, "compute reads busy")
	}
	if err := s.policy.authorize(plan); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, ComputeTimeout)
	defer cancel()
	var reply *pb.ComputeReadResponse
	err := withRedisRequestOwnership(ctx, s.admission, func(owned context.Context) error {
		return s.withProjection(owned, plan, func(_ context.Context, _ computeSnapshot, result *pb.ComputeReadResponse) error {
			reply = result
			return nil
		})
	})
	if err := computeProjectionError(ctx, err); err != nil {
		return nil, err
	}
	return reply, nil
}

func computeProjectionError(ctx context.Context, err error) error {
	// Discard the entire projection on a terminal ownership failure.
	if ctx.Err() != nil {
		return errors.WithStack(status.FromContextError(ctx.Err()).Err())
	}
	if errors.IsAny(err, errComputeLimit, store.ErrReadBudgetExceeded) {
		return grpcStatusError(codes.OutOfRange, "compute read limit exceeded")
	}
	if errors.Is(err, kv.ErrReadBudgetUnsupported) {
		return grpcStatusError(codes.FailedPrecondition, "storage peer does not support bounded reads")
	}
	if err != nil {
		return grpcStatusError(codes.Unavailable, "storage read unavailable")
	}
	return nil
}

var errComputeLimit = errors.New("compute projection exceeds limit")

type computeSnapshot struct {
	request *kv.ReadRequest
	timed   kv.TimedReadSnapshot
	version uint64
}

func (s *computeAccess) withProjection(ctx context.Context, plan *pb.ComputeReadRequest, use func(context.Context, computeSnapshot, *pb.ComputeReadResponse) error) error {
	request := kv.NewReadRequest(ctx, s.coord, s.store, s.tracker)
	defer request.Close()
	ctx = store.WithReadByteBudget(request.Context(), ComputeMaxReplyBytes)
	version := s.store.ReadFenceRouteVersion()
	timed, err := kv.BeginTimedReadTimestampWithResample(ctx, s.coord, s.store, "compute read")
	if err != nil {
		return errors.WithStack(err)
	}
	if version != s.store.ReadFenceRouteVersion() {
		return errors.WithStack(store.ErrWriteConflict)
	}
	snapshot := computeSnapshot{request: request, timed: timed, version: version}
	reply := &pb.ComputeReadResponse{Version: plan.Version, UnixMillis: timed.Instant.UnixMilli()}
	if err := snapshot.execute(ctx, plan, reply); err != nil {
		return err
	}
	if err := timed.ValidateAllGroups(ctx); err != nil {
		return errors.WithStack(err)
	}
	// Timed validation alone cannot detect a catalog change, including
	// a cutover that preserves the set of participating groups.
	if version != s.store.ReadFenceRouteVersion() {
		return errors.WithStack(store.ErrWriteConflict)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return use(ctx, snapshot, reply)
}

func (s computeSnapshot) execute(ctx context.Context, plan *pb.ComputeReadRequest, reply *pb.ComputeReadResponse) error {
	for _, probe := range plan.Probes {
		result := &pb.ComputeResult{}
		if !skipRedisGetProbe(plan.Owner, probe, reply) {
			if err := s.probe(ctx, plan.Owner, probe, result); err != nil {
				return err
			}
		}
		reply.Results = append(reply.Results, result)
		if proto.Size(reply) > ComputeMaxReplyBytes {
			return errComputeLimit
		}
		if result.Found && probe.StopOnHit {
			break
		}
	}
	return nil
}

func (s computeSnapshot) probe(ctx context.Context, owner []byte, probe *pb.ComputeProbe, result *pb.ComputeResult) error {
	key := probe.Key
	switch probe.Kind {
	case pb.ComputeProbe_VALUE, pb.ComputeProbe_EXISTS:
		return s.point(ctx, probe, result)
	case pb.ComputeProbe_PREFIX_EXISTS:
		if isLegacyListMetaDeltaPrefix(key) {
			return s.legacyDeltaPresence(ctx, owner, key, result)
		}
		keys, err := s.request.ScanKeysWithFence(ctx, s.timed.ReadSnapshot(), key, store.PrefixScanEnd(key), 1, 0, s.version)
		if err != nil {
			return errors.WithStack(err)
		}
		result.Found = len(keys) != 0
	case pb.ComputeProbe_PREFIX_VALUES:
		return s.deltaValues(ctx, key, result)
	case pb.ComputeProbe_UNSPECIFIED:
		return errors.WithStack(kv.ErrReadSnapshotScope)
	default:
		return errors.WithStack(kv.ErrReadSnapshotScope)
	}
	return nil
}

func (s computeSnapshot) point(ctx context.Context, probe *pb.ComputeProbe, result *pb.ComputeResult) error {
	value, err := s.request.GetWithFence(ctx, s.timed.ReadSnapshot(), probe.Key, 0, s.version)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	result.Found = true
	if probe.Kind == pb.ComputeProbe_VALUE {
		result.Values = [][]byte{value}
	}
	return nil
}

func (s computeSnapshot) deltaRows(ctx context.Context, start, end []byte, limit int) ([]*store.KVPair, error) {
	rows, err := s.request.ScanWithFence(ctx, s.timed.ReadSnapshot(), start, end, limit, false, 0, s.version, nil, nil)
	return rows, errors.WithStack(err)
}

func (s computeSnapshot) deltaValues(ctx context.Context, key []byte, result *pb.ComputeResult) error {
	rows, err := s.deltaRows(ctx, key, store.PrefixScanEnd(key), store.MaxDeltaScanLimit+1)
	if err != nil {
		return err
	}
	if len(rows) > store.MaxDeltaScanLimit {
		return errComputeLimit
	}
	for _, row := range rows {
		result.Values = append(result.Values, row.Value)
	}
	result.Found = len(rows) != 0
	return nil
}

// Old list deltas share a physical prefix with other owners' list metadata.
// Neither their bytes nor a false positive may escape the storage boundary.
func (s computeSnapshot) legacyDeltaPresence(ctx context.Context, owner, key []byte, result *pb.ComputeResult) error {
	end := store.PrefixScanEnd(key)
	found, err := legacyListDeltaExists(ctx, owner, key, func(start []byte, limit int) ([]*store.KVPair, error) {
		return s.deltaRows(ctx, start, end, limit)
	})
	result.Found = found
	return err
}
