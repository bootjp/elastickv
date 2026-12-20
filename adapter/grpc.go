package adapter

import (
	"context"
	"log/slog"
	"os"
	"sync"

	"github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/keyviz"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/spaolacci/murmur3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ pb.RawKVServer = (*GRPCServer)(nil)
var _ pb.TransactionalKVServer = (*GRPCServer)(nil)

type GRPCServer struct {
	log            *slog.Logger
	grpcTranscoder *grpcTranscoder
	coordinator    kv.Coordinator
	store          store.MVCCStore
	readTracker    *kv.ActiveTimestampTracker
	readBlocked    func() bool

	closeStore bool
	closeOnce  sync.Once
	closeErr   error

	pb.UnimplementedRawKVServer
	pb.UnimplementedTransactionalKVServer
}

type rawReadFenceGetter interface {
	GetAtWithReadFence(ctx context.Context, key []byte, ts uint64, groupID uint64, readRouteVersion uint64) ([]byte, error)
}

type rawReadFenceCommitTSReader interface {
	LatestCommitTSWithReadFence(ctx context.Context, key []byte, readRouteVersion uint64) (uint64, bool, error)
}

type rawGroupCommitTSReader interface {
	LatestCommitTSGroupWithReadFence(ctx context.Context, key []byte, groupID uint64, readRouteVersion uint64) (uint64, bool, error)
}

type rawReadFenceScanner interface {
	ScanAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, reverse bool, groupID uint64, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error)
}

type rawReadFenceKeyScanner interface {
	ScanKeysAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, groupID uint64, readRouteVersion uint64) ([][]byte, error)
}

type rawReadFenceVersioner interface {
	ReadRouteVersion() uint64
}

type GRPCServerOption func(*GRPCServer)

type rawGroupGetter interface {
	GetGroupAt(ctx context.Context, groupID uint64, key []byte, ts uint64) ([]byte, error)
}

type rawGroupScanner interface {
	ScanGroupAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error)
}

// rawVersionPresenceReader answers "does this key have a committed version at
// or before ts" for a specific group, which the newest-commit-timestamp reply
// cannot express.
type rawVersionPresenceReader interface {
	VersionExistsAtOrBeforeGroupWithReadFence(ctx context.Context, key []byte, groupID uint64, ts uint64, readRouteVersion uint64) (bool, bool, error)
}

type rawVersionPresenceBatchReader interface {
	VersionsExistAtOrBeforeGroupWithReadFence(ctx context.Context, keys [][]byte, groupID uint64, ts uint64, readRouteVersion uint64) ([]bool, bool, error)
}

type rawGroupReverseScanner interface {
	ReverseScanGroupAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error)
}

type rawGroupKeyScanner interface {
	ScanGroupKeysAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([][]byte, error)
}

type rawGroupCommitFloorReader interface {
	GroupCommittedTimestampFloor(ctx context.Context, groupID uint64) (uint64, error)
}

func WithCloseStore() GRPCServerOption {
	return func(s *GRPCServer) {
		s.closeStore = true
	}
}

func WithGRPCReadGate(blocked func() bool) GRPCServerOption {
	return func(s *GRPCServer) {
		s.readBlocked = blocked
	}
}

func NewGRPCServer(store store.MVCCStore, coordinate kv.Coordinator, opts ...GRPCServerOption) *GRPCServer {
	s := &GRPCServer{
		log: slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		})),
		grpcTranscoder: newGrpcGrpcTranscoder(),
		coordinator:    kv.WithKeyVizLabel(coordinate, keyviz.LabelRawKV),
		store:          store,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(s)
	}
	return s
}

func (r *GRPCServer) requireReadReady() error {
	if r != nil && r.readBlocked != nil && r.readBlocked() {
		//nolint:wrapcheck // Preserve the gRPC status code for startup readers.
		return status.Error(codes.Unavailable, "startup rotation has not completed")
	}
	return nil
}

func (r *GRPCServer) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		if !r.closeStore || r.store == nil {
			return
		}
		if err := r.store.Close(); err != nil {
			r.closeErr = errors.WithStack(err)
		}
	})
	return r.closeErr
}

func (r *GRPCServer) observeGRPCPointRead(ctx context.Context, key []byte, groupID uint64) {
	if r.coordinator == nil || !r.grpcServesGroupRead(key, groupID) {
		return
	}
	if groupID != 0 {
		router, ok := r.coordinator.(kv.GroupRoutableCoordinator)
		if !ok || router.EngineGroupIDForKey(key) != groupID {
			kv.MarkUnattributableClientReadThrough(r.coordinator, 0)
			return
		}
	}
	kv.ObserveReadForKeyThrough(r.coordinator, ctx, key)
}

func (r *GRPCServer) grpcServesGroupRead(key []byte, groupID uint64) bool {
	if groupID == 0 {
		return r.coordinator.IsLeaderForKey(key)
	}
	if groups, ok := r.coordinator.(kv.GroupLeaderRoutableCoordinator); ok {
		return groups.IsLeaderForGroup(groupID)
	}
	return r.coordinator.IsLeaderForKey(key)
}

func (r *GRPCServer) markGRPCScanRead(groupID uint64, start, end []byte, keys [][]byte) {
	if r.coordinator == nil || !r.grpcServesScan(groupID, start, end, keys) {
		return
	}
	kv.MarkUnattributableClientReadThrough(r.coordinator, 0)
}

func (r *GRPCServer) grpcServesScan(groupID uint64, start, end []byte, keys [][]byte) bool {
	if groupID != 0 {
		if groups, ok := r.coordinator.(kv.GroupLeaderRoutableCoordinator); ok {
			return groups.IsLeaderForGroup(groupID)
		}
		return r.coordinator.IsLeader()
	}
	if routes, ok := r.store.(interface {
		ReadFenceTargetsForRange([]byte, []byte) []kv.ReadFenceTarget
	}); ok {
		if targets := routes.ReadFenceTargetsForRange(start, end); len(targets) != 0 {
			return r.grpcServesScanTargets(targets)
		}
	}
	for _, key := range keys {
		if r.coordinator.IsLeaderForKey(key) {
			return true
		}
	}
	if len(keys) != 0 {
		return false
	}
	return r.coordinator.IsLeaderForKey(start)
}

func (r *GRPCServer) grpcServesScanTargets(targets []kv.ReadFenceTarget) bool {
	groups, groupAware := r.coordinator.(kv.GroupLeaderRoutableCoordinator)
	if !groupAware {
		return true
	}
	for _, target := range targets {
		if target.GroupID != 0 && groups.IsLeaderForGroup(target.GroupID) ||
			target.GroupID == 0 && r.coordinator.IsLeaderForKey(target.Key) {
			return true
		}
	}
	return false
}

func (r *GRPCServer) RawGet(ctx context.Context, req *pb.RawGetRequest) (response *pb.RawGetResponse, err error) {
	var readTS uint64
	defer func() {
		err = projectRawReadHandoffError(err)
		r.traceRawGet(ctx, req, readTS, response, err)
	}()
	return retryRawReadHandoff(ctx, req, func(ctx context.Context) (*pb.RawGetResponse, error) {
		readTS = 0
		readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
		defer readRequest.Close()
		ctx = readRequest.Context()
		if err := r.requireReadReady(); err != nil {
			return nil, errors.WithStack(err)
		}
		snapshot, err := resolveRawReadSnapshot(ctx, readRequest, req.GetTs(), req.GetGroupId(), req.GetKey())
		if err != nil {
			return nil, errors.WithStack(err)
		}
		readTS = snapshot.Timestamp()
		if req.GetNeedCommitTs() {
			return r.rawGetVersion(ctx, readRequest, snapshot, req)
		}
		return r.rawGetValue(ctx, readRequest, snapshot, req)
	})
}

func (r *GRPCServer) rawGetValue(ctx context.Context, readRequest *kv.ReadRequest, snapshot kv.ReadSnapshot, req *pb.RawGetRequest) (*pb.RawGetResponse, error) {
	var v []byte
	var err error
	if _, ok := r.store.(rawReadFenceGetter); ok {
		v, err = readRequest.GetWithFence(ctx, snapshot, req.Key, req.GetGroupId(), r.readRouteVersion(req.GetReadRouteVersion()))
	} else if req.GetReadRouteVersion() != 0 {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw get with read fence requires a read-fence-aware store"))
	} else if groupID := req.GetGroupId(); groupID != 0 {
		if _, ok := r.store.(rawGroupGetter); !ok {
			return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw get with explicit group requires a group-aware store"))
		}
		v, err = readRequest.GetGroup(ctx, snapshot, groupID, req.Key)
	} else {
		v, err = readRequest.Get(ctx, snapshot, req.Key)
	}
	r.observeGRPCPointRead(ctx, req.GetKey(), req.GetGroupId())
	if errors.Is(err, store.ErrKeyNotFound) {
		return &pb.RawGetResponse{Value: nil, Exists: false}, nil
	}
	if errors.Is(err, store.ErrReadTSCompacted) {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, store.ErrReadTSCompacted.Error()))
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	r.logGet(ctx, req.Key, v)
	return &pb.RawGetResponse{Value: v, Exists: true}, nil
}

func (r *GRPCServer) logGet(ctx context.Context, key, value []byte) {
	if r.log.Enabled(ctx, slog.LevelInfo) {
		r.log.InfoContext(ctx, "Get",
			slog.String("key", string(key)),
			slog.String("value", string(value)))
	}
}

func (r *GRPCServer) rawGetVersion(ctx context.Context, readRequest *kv.ReadRequest, snapshot kv.ReadSnapshot, req *pb.RawGetRequest) (*pb.RawGetResponse, error) {
	record, err := readRequest.GetVersionWithFence(ctx, snapshot, req.GetKey(), req.GetGroupId(), r.readRouteVersion(req.GetReadRouteVersion()))
	r.observeGRPCPointRead(ctx, req.GetKey(), req.GetGroupId())
	if errors.Is(err, store.ErrKeyNotFound) {
		return &pb.RawGetResponse{Version: &pb.RawGetResponse_Missing{Missing: true}}, nil
	}
	if errors.Is(err, store.ErrReadTSCompacted) {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, store.ErrReadTSCompacted.Error()))
	}
	if err := versionedGetError(record, err); err != nil {
		return nil, err
	}
	if len(record.ScopedVersion) != 0 {
		return &pb.RawGetResponse{Value: record.Value, Exists: true, Version: &pb.RawGetResponse_ScopedVersion{ScopedVersion: record.ScopedVersion}}, nil
	}
	return &pb.RawGetResponse{Value: record.Value, Exists: true, Version: &pb.RawGetResponse_CommitTs{CommitTs: record.TS}}, nil
}

func versionedGetResponse(record store.VersionedValue) *pb.GetResponse {
	if len(record.ScopedVersion) != 0 {
		return &pb.GetResponse{Value: record.Value, Version: &pb.GetResponse_ScopedVersion{ScopedVersion: record.ScopedVersion}}
	}
	return &pb.GetResponse{Value: record.Value, Version: &pb.GetResponse_CommitTs{CommitTs: record.TS}}
}

func versionedGetError(record store.VersionedValue, err error) error {
	if errors.Is(err, kv.ErrVersionCASUnavailable) {
		return errors.WithStack(status.Error(codes.FailedPrecondition, "version token admission unavailable"))
	}
	if errors.Is(err, store.ErrNotSupported) || (err == nil && record.TS == 0) {
		return errors.WithStack(status.Error(codes.Unimplemented, "commit timestamp is unavailable for this read"))
	}
	return errors.WithStack(err)
}

// rawGroupWatermark answers the keyless leader-fenced watermark for one Raft
// group. LeaderFenced is set because the floor is read behind that group's own
// leader fence, which is what makes it usable as a read watermark.
func (r *GRPCServer) rawGroupWatermark(ctx context.Context, groupID uint64) (*pb.RawLatestCommitTSResponse, error) {
	reader, ok := r.store.(rawGroupCommitFloorReader)
	if !ok {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition,
			"group watermark requires a group-aware store"))
	}
	ts, err := reader.GroupCommittedTimestampFloor(ctx, groupID)
	if err != nil {
		return nil, rawGroupWatermarkError(err)
	}
	return &pb.RawLatestCommitTSResponse{
		Ts:           ts,
		Exists:       ts > 0,
		GroupId:      groupID,
		LeaderFenced: true,
	}, nil
}

func rawGroupWatermarkError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return errors.WithStack(status.Error(codes.Canceled, "group watermark canceled"))
	case errors.Is(err, context.DeadlineExceeded):
		return errors.WithStack(status.Error(codes.DeadlineExceeded, "group watermark deadline exceeded"))
	case errors.Is(err, kv.ErrLeaderNotFound),
		errors.Is(err, kv.ErrTSOCommitFloorUnavailable),
		errors.Is(err, raftengine.ErrNotLeader),
		errors.Is(err, raftengine.ErrLeadershipLost),
		errors.Is(err, raftengine.ErrLeadershipTransferInProgress):
		return errors.WithStack(status.Error(codes.Unavailable, "group watermark unavailable"))
	default:
		return errors.WithStack(status.Error(codes.Internal, "group watermark failed"))
	}
}

func (r *GRPCServer) RawLatestCommitTS(ctx context.Context, req *pb.RawLatestCommitTSRequest) (*pb.RawLatestCommitTSResponse, error) {
	if err := r.requireReadReady(); err != nil {
		return nil, err
	}
	readRouteVersion := r.readRouteVersion(req.GetReadRouteVersion())
	if len(req.GetKeyBatch()) > 0 {
		keys, err := pb.DecodeRawLatestCommitTSKeyBatch(req.GetKeyBatch(), maxGRPCScanLimit)
		if err != nil {
			return nil, errors.WithStack(status.Error(codes.InvalidArgument, err.Error()))
		}
		for _, key := range keys {
			r.observeGRPCPointRead(ctx, key, req.GetGroupId())
		}
		visible, visibleSupported, err := r.rawVersionsVisibleAt(ctx, req, keys, readRouteVersion)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return &pb.RawLatestCommitTSResponse{
			VersionVisibleResults:   visible,
			VersionVisibleSupported: visibleSupported,
		}, nil
	}
	if len(req.GetKey()) == 0 {
		kv.MarkUnattributableClientReadThrough(r.coordinator, 0)
	} else {
		r.observeGRPCPointRead(ctx, req.GetKey(), req.GetGroupId())
	}
	return r.rawLatestCommitTSSingle(ctx, req, readRouteVersion)
}

func (r *GRPCServer) rawLatestCommitTSSingle(ctx context.Context, req *pb.RawLatestCommitTSRequest, readRouteVersion uint64) (*pb.RawLatestCommitTSResponse, error) {
	// A group id with no key is the leader-fenced group watermark. With a key
	// it selects the group for a per-key read instead, further down -- the two
	// share the field, so the key is what tells them apart. A key_batch request
	// never reaches here, so this stays a single-key decision.
	if groupID := req.GetGroupId(); groupID != 0 && len(req.GetKey()) == 0 {
		return r.rawGroupWatermark(ctx, groupID)
	}
	key := req.GetKey()
	if len(key) == 0 {
		// No key: return the store's global last-committed watermark.
		// Used by followers to obtain the leader's authoritative LastCommitTS
		// without per-key overhead, enabling consistent-read snapshot alignment.
		ts := r.store.LastCommitTS()
		return &pb.RawLatestCommitTSResponse{
			Ts:     ts,
			Exists: ts > 0,
		}, nil
	}

	ts, exists, err := r.rawKeyCommitTS(ctx, req, key, readRouteVersion)
	if err != nil {
		return nil, err
	}
	visible, visibleSupported, err := r.rawVersionVisibleAt(ctx, req, readRouteVersion)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	exact, exactSupported, err := r.rawExactVersionAt(ctx, req, readRouteVersion)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &pb.RawLatestCommitTSResponse{
		Ts:                      ts,
		Exists:                  exists,
		VersionVisible:          visible,
		VersionVisibleSupported: visibleSupported,
		ExactVersionExists:      exact,
		ExactVersionSupported:   exactSupported,
	}, nil
}

func (r *GRPCServer) rawExactVersionAt(ctx context.Context, req *pb.RawLatestCommitTSRequest, readRouteVersion uint64) (bool, bool, error) {
	if req.GetExactVersionAtTs() == 0 {
		return false, false, nil
	}
	if req.GetGroupId() != 0 {
		reader, ok := r.store.(interface {
			CommittedVersionAtGroupWithReadFence(context.Context, []byte, uint64, uint64, uint64) (bool, error)
		})
		if !ok {
			return false, false, errors.WithStack(status.Error(codes.FailedPrecondition, "exact-version group proof requires a group-aware store"))
		}
		exists, err := reader.CommittedVersionAtGroupWithReadFence(ctx, req.GetKey(), req.GetGroupId(), req.GetExactVersionAtTs(), readRouteVersion)
		return exists, true, errors.Wrap(err, "probe committed group version")
	}
	if reader, ok := r.store.(interface {
		CommittedVersionAtWithReadFence(context.Context, []byte, uint64, uint64) (bool, error)
	}); ok {
		exists, err := reader.CommittedVersionAtWithReadFence(ctx, req.GetKey(), req.GetExactVersionAtTs(), readRouteVersion)
		return exists, true, errors.Wrap(err, "probe committed version")
	}
	if readRouteVersion != 0 {
		return false, false, errors.WithStack(status.Error(codes.FailedPrecondition, "exact-version probe requires a route-fenced store"))
	}
	exists, err := r.store.CommittedVersionAt(ctx, req.GetKey(), req.GetExactVersionAtTs())
	return exists, true, errors.Wrap(err, "probe committed version")
}

func (r *GRPCServer) rawVersionsVisibleAt(ctx context.Context, req *pb.RawLatestCommitTSRequest, keys [][]byte, readRouteVersion uint64) ([]bool, bool, error) {
	out := make([]bool, len(keys))
	at := req.GetVersionVisibleAtTs()
	if at == 0 {
		return out, false, nil
	}
	if reader, ok := r.store.(rawVersionPresenceBatchReader); ok {
		visible, supported, err := reader.VersionsExistAtOrBeforeGroupWithReadFence(ctx, keys, req.GetGroupId(), at, readRouteVersion)
		return visible, supported, errors.WithStack(err)
	}
	reader, ok := r.store.(rawVersionPresenceReader)
	if !ok {
		return out, false, nil
	}
	for i, key := range keys {
		visible, supported, err := reader.VersionExistsAtOrBeforeGroupWithReadFence(ctx, key, req.GetGroupId(), at, readRouteVersion)
		if err != nil {
			return nil, false, errors.WithStack(err)
		}
		if !supported {
			return out, false, nil
		}
		out[i] = visible
	}
	return out, true, nil
}

// rawKeyCommitTS resolves the per-key latest commit timestamp through whichever
// reader the store implements: an explicit group, a read-fence-aware store, or
// the plain reader. Split out of RawLatestCommitTS to keep that handler inside
// the cyclop budget once the readiness gate and the group-watermark branch both
// landed in front of it.
func (r *GRPCServer) rawKeyCommitTS(
	ctx context.Context,
	req *pb.RawLatestCommitTSRequest,
	key []byte,
	readRouteVersion uint64,
) (uint64, bool, error) {
	if groupID := req.GetGroupId(); groupID != 0 {
		groupReader, ok := r.store.(rawGroupCommitTSReader)
		if !ok {
			return 0, false, errors.WithStack(status.Error(codes.FailedPrecondition, "latest commit timestamp for an explicit group requires a group-aware store"))
		}
		ts, exists, err := groupReader.LatestCommitTSGroupWithReadFence(ctx, key, groupID, readRouteVersion)
		return ts, exists, errors.WithStack(err)
	}
	if fenceReader, ok := r.store.(rawReadFenceCommitTSReader); ok {
		ts, exists, err := fenceReader.LatestCommitTSWithReadFence(ctx, key, readRouteVersion)
		return ts, exists, errors.WithStack(err)
	}
	if req.GetReadRouteVersion() != 0 {
		return 0, false, errors.WithStack(status.Error(codes.FailedPrecondition, "latest commit timestamp with read fence requires a read-fence-aware store"))
	}
	ts, exists, err := r.store.LatestCommitTS(ctx, key)
	return ts, exists, errors.WithStack(err)
}

// rawVersionVisibleAt answers the optional version_visible_at_ts probe. The
// second bool tells the caller whether this server answered it at all, so a
// store that cannot check presence never looks like "no version exists".
func (r *GRPCServer) rawVersionVisibleAt(ctx context.Context, req *pb.RawLatestCommitTSRequest, readRouteVersion uint64) (bool, bool, error) {
	at := req.GetVersionVisibleAtTs()
	if at == 0 {
		return false, false, nil
	}
	reader, ok := r.store.(rawVersionPresenceReader)
	if !ok {
		return false, false, nil
	}
	visible, supported, err := reader.VersionExistsAtOrBeforeGroupWithReadFence(ctx, req.GetKey(), req.GetGroupId(), at, readRouteVersion)
	return visible, supported, errors.WithStack(err)
}

func (r *GRPCServer) RawScanAt(ctx context.Context, req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()
	if err := r.requireReadReady(); err != nil {
		return nil, errors.WithStack(err)
	}
	limit, err := kv.RawKVScanLimit(req.GetLimit())
	if err != nil {
		return &pb.RawScanAtResponse{Kv: nil}, errors.WithStack(err)
	}

	var snapshot kv.ReadSnapshot
	switch {
	case req.GetTs() != 0:
		snapshot, err = readRequest.Historical(ctx, req.GetTs())
	case req.GetGroupId() != 0:
		snapshot, err = readRequest.LatestTargets(ctx, "grpc group read", []kv.ReadFenceTarget{{GroupID: req.GetGroupId()}})
	default:
		snapshot, err = readRequest.Latest(ctx, "grpc latest read")
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	// Keep the extra row inside the receiver. A zero limit still returns
	// an empty page and therefore has no continuation key.
	fetchLimit := limit + min(limit, 1)
	if req.GetKeysOnly() {
		keys, err := r.rawScanKeysAt(ctx, readRequest, snapshot, req, fetchLimit)
		if err != nil {
			r.markGRPCScanRead(req.GetGroupId(), req.GetStartKey(), req.GetEndKey(), nil)
			return rawScanErrorResponse(err)
		}
		keys, hasNext := trimRawScanPage(keys, limit)
		r.markGRPCScanRead(req.GetGroupId(), req.GetStartKey(), req.GetEndKey(), keys)
		return &pb.RawScanAtResponse{Kv: rawKeyPairs(keys), HasNext: hasNext}, nil
	}

	res, err := r.rawScanAt(ctx, req, fetchLimit, snapshot.Timestamp())
	if err != nil {
		r.markGRPCScanRead(req.GetGroupId(), req.GetStartKey(), req.GetEndKey(), nil)
		return rawScanErrorResponse(err)
	}
	res, hasNext := trimRawScanPage(res, limit)
	r.markGRPCScanRead(req.GetGroupId(), req.GetStartKey(), req.GetEndKey(), storeKeysFromKVPairs(res))
	return &pb.RawScanAtResponse{Kv: rawKvPairs(res), HasNext: hasNext}, nil
}

func trimRawScanPage[T any](rows []T, limit int) ([]T, *bool) {
	hasNext := len(rows) > limit
	return rows[:min(len(rows), limit)], &hasNext
}

func (r *GRPCServer) rawScanKeysAt(ctx context.Context, readRequest *kv.ReadRequest, snapshot kv.ReadSnapshot, req *pb.RawScanAtRequest, limit int) ([][]byte, error) {
	if req.GetReverse() {
		return r.rawReverseScanKeysAt(ctx, readRequest, snapshot, req, limit)
	}
	readTS := snapshot.Timestamp()
	_, readFenceAware := r.store.(rawReadFenceScanner)
	if readFenceAware || req.GetRouteBoundsPresent() || req.GetReadRouteVersion() != 0 {
		return r.rawScanKeysAtWithReadFence(ctx, req, limit, readTS)
	}
	if groupID := req.GetGroupId(); groupID != 0 {
		return r.rawScanExplicitGroupKeysAt(ctx, req, groupID, limit, readTS)
	}
	keys, err := requestScanKeysAt(ctx, r.store, req.StartKey, req.EndKey, limit, readTS)
	return keys, errors.WithStack(err)
}

func (r *GRPCServer) rawScanKeysAtWithReadFence(ctx context.Context, req *pb.RawScanAtRequest, limit int, readTS uint64) ([][]byte, error) {
	readRouteVersion := r.readRouteVersion(req.GetReadRouteVersion())
	if !req.GetRouteBoundsPresent() {
		if keyScanner, ok := r.store.(rawReadFenceKeyScanner); ok {
			keys, err := requestScanKeysAtWithReadFence(ctx, keyScanner, req.StartKey, req.EndKey, limit, readTS, req.GetGroupId(), readRouteVersion)
			return keys, errors.WithStack(err)
		}
	}
	fenceScanner, ok := r.store.(rawReadFenceScanner)
	if !ok {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw key scan with read fence requires a read-fence-aware store"))
	}
	routeStart, routeEnd := rawScanRouteBounds(req)
	kvs, err := requestScanAtWithReadFence(ctx, fenceScanner, req.StartKey, req.EndKey, limit, readTS, req.GetReverse(), req.GetGroupId(), readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return storeKeysFromKVPairs(kvs), nil
}

func (r *GRPCServer) rawScanExplicitGroupKeysAt(
	ctx context.Context,
	req *pb.RawScanAtRequest,
	groupID uint64,
	limit int,
	readTS uint64,
) ([][]byte, error) {
	groupScanner, ok := r.store.(rawGroupKeyScanner)
	if !ok {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw key scan with explicit group requires a group-aware store"))
	}
	keys, err := requestScanGroupKeysAt(ctx, groupScanner, groupID, req.StartKey, req.EndKey, limit, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return keys, nil
}

func (r *GRPCServer) rawReverseScanKeysAt(ctx context.Context, readRequest *kv.ReadRequest, snapshot kv.ReadSnapshot, req *pb.RawScanAtRequest, limit int) ([][]byte, error) {
	_, readFenceAware := r.store.(rawReadFenceScanner)
	routeStart, routeEnd := rawScanRouteBounds(req)
	opts := kv.ReverseKeyScanOptions{
		GroupID: req.GetGroupId(), ReadRouteVersion: r.readRouteVersion(req.GetReadRouteVersion()),
		RouteStart: routeStart, RouteEnd: routeEnd,
		RequireReadFence: readFenceAware || req.GetRouteBoundsPresent(),
	}
	kvs, err := readRequest.ReverseScanKeyRows(ctx, snapshot, req.StartKey, req.EndKey, limit, opts)
	if errors.Is(err, store.ErrNotSupported) {
		return nil, errors.WithStack(status.Error(codes.Unimplemented, "reverse keys-only scan is unsupported by the store"))
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return storeKeysFromKVPairs(kvs), nil
}

func rawScanErrorResponse(err error) (*pb.RawScanAtResponse, error) {
	if errors.Is(err, store.ErrReadTSCompacted) {
		return &pb.RawScanAtResponse{Kv: nil}, errors.WithStack(status.Error(codes.FailedPrecondition, store.ErrReadTSCompacted.Error()))
	}
	return &pb.RawScanAtResponse{Kv: nil}, errors.WithStack(err)
}

func (r *GRPCServer) rawScanAt(ctx context.Context, req *pb.RawScanAtRequest, limit int, readTS uint64) ([]*store.KVPair, error) {
	// A read-fence-aware store is consulted first even for explicit-group
	// reverse scans. Taking the legacy group shortcut ahead of it skipped both
	// server-side read_route_version stamping and the migration read fence, so
	// a follower or proxy could reverse-scan a selected group straight past a
	// fence the value and key paths enforce.
	if fenceScanner, ok := r.store.(rawReadFenceScanner); ok {
		routeStart, routeEnd := rawScanRouteBounds(req)
		res, err := requestScanAtWithReadFence(ctx, fenceScanner, req.StartKey, req.EndKey, limit, readTS, req.GetReverse(), req.GetGroupId(), r.readRouteVersion(req.GetReadRouteVersion()), routeStart, routeEnd)
		return res, errors.WithStack(err)
	}
	if rawScanCanUseExplicitGroupReverse(req) {
		if _, ok := r.store.(rawGroupReverseScanner); ok {
			return r.rawScanAtExplicitGroup(ctx, req, req.GetGroupId(), limit, readTS)
		}
	}
	return r.rawScanAtWithoutReadFence(ctx, req, limit, readTS)
}

func rawScanCanUseExplicitGroupReverse(req *pb.RawScanAtRequest) bool {
	return req.GetGroupId() != 0 &&
		req.GetReverse() &&
		!req.GetRouteBoundsPresent() &&
		req.GetReadRouteVersion() == 0
}

func (r *GRPCServer) rawScanAtWithoutReadFence(ctx context.Context, req *pb.RawScanAtRequest, limit int, readTS uint64) ([]*store.KVPair, error) {
	if req.GetRouteBoundsPresent() || req.GetReadRouteVersion() != 0 {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw scan with read fence requires a read-fence-aware store"))
	}
	if groupID := req.GetGroupId(); groupID != 0 {
		return r.rawScanAtExplicitGroup(ctx, req, groupID, limit, readTS)
	}
	if req.GetReverse() {
		res, err := requestReverseScanAt(ctx, r.store, req.StartKey, req.EndKey, limit, readTS)
		return res, errors.WithStack(err)
	}
	res, err := requestScanAt(ctx, r.store, req.StartKey, req.EndKey, limit, readTS)
	return res, errors.WithStack(err)
}

func rawScanRouteBounds(req *pb.RawScanAtRequest) ([]byte, []byte) {
	if req == nil || !req.GetRouteBoundsPresent() {
		return nil, nil
	}
	routeStart := req.GetRouteStart()
	routeEnd := req.GetRouteEnd()
	if routeStart == nil {
		routeStart = []byte{}
	}
	if routeEnd == nil {
		routeEnd = []byte{}
	}
	return routeStart, routeEnd
}

func (r *GRPCServer) readRouteVersion(requested uint64) uint64 {
	if requested != 0 {
		return requested
	}
	versioner, ok := r.store.(rawReadFenceVersioner)
	if !ok {
		return 0
	}
	return versioner.ReadRouteVersion()
}

func (r *GRPCServer) rawScanAtExplicitGroup(
	ctx context.Context,
	req *pb.RawScanAtRequest,
	groupID uint64,
	limit int,
	readTS uint64,
) ([]*store.KVPair, error) {
	if req.GetReverse() {
		groupScanner, ok := r.store.(rawGroupReverseScanner)
		if !ok {
			return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "reverse raw scan with explicit group requires a group-aware store"))
		}
		res, err := requestReverseScanGroupAt(ctx, groupScanner, groupID, req.StartKey, req.EndKey, limit, readTS)
		return res, errors.WithStack(err)
	}
	groupScanner, ok := r.store.(rawGroupScanner)
	if !ok {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "raw scan with explicit group requires a group-aware store"))
	}
	res, err := requestScanGroupAt(ctx, groupScanner, groupID, req.StartKey, req.EndKey, limit, readTS)
	return res, errors.WithStack(err)
}

// Keep the transactional scan and point-probe batch limits independent of RawKV.
const maxGRPCScanLimit = store.MaxDeltaScanLimit + 1

func grpcScanLimit(limit int) (int, error) {
	if limit < 0 {
		return 0, errors.WithStack(kv.ErrInvalidRequest)
	}
	if limit > maxGRPCScanLimit {
		return 0, errors.WithStack(kv.ErrInvalidRequest)
	}
	return limit, nil
}

func rawKvPairs(res []*store.KVPair) []*pb.RawKVPair {
	out := make([]*pb.RawKVPair, 0, len(res))
	for _, kvp := range res {
		if kvp == nil {
			continue
		}
		out = append(out, &pb.RawKVPair{
			Key:   kvp.Key,
			Value: kvp.Value,
		})
	}
	return out
}

func rawKeyPairs(keys [][]byte) []*pb.RawKVPair {
	out := make([]*pb.RawKVPair, 0, len(keys))
	for _, key := range keys {
		out = append(out, &pb.RawKVPair{Key: key})
	}
	return out
}

func storeKeysFromKVPairs(kvs []*store.KVPair) [][]byte {
	keys := make([][]byte, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		keys = append(keys, kvp.Key)
	}
	return keys
}

func (r *GRPCServer) RawPut(ctx context.Context, req *pb.RawPutRequest) (response *pb.RawPutResponse, err error) {
	defer func() { r.traceRawPut(ctx, req, response, err) }()
	if err := validatePublicMutationKey(req.GetKey()); err != nil {
		return nil, err
	}
	res, err := r.dispatchRawHandoff(ctx, req.GetKey(), len(req.GetKey())+len(req.GetValue()), func() (*kv.OperationGroup[kv.OP], error) {
		return r.grpcTranscoder.RawPutToRequest(req)
	})
	if err != nil {
		return &pb.RawPutResponse{
			CommitIndex: uint64(0),
			Success:     false,
		}, projectPublicGRPCMutationError(err)
	}
	if res == nil || res.CommitIndex == 0 {
		return &pb.RawPutResponse{Success: false}, projectPublicGRPCMutationError(kv.ErrTransactionOutcomeUnknown)
	}

	return &pb.RawPutResponse{
		CommitIndex: res.CommitIndex,
		Success:     true,
	}, nil
}

func (r *GRPCServer) RawDelete(ctx context.Context, req *pb.RawDeleteRequest) (*pb.RawDeleteResponse, error) {
	if err := validatePublicMutationKey(req.GetKey()); err != nil {
		return nil, err
	}
	res, err := r.dispatchRawHandoff(ctx, req.GetKey(), len(req.GetKey()), func() (*kv.OperationGroup[kv.OP], error) {
		return r.grpcTranscoder.RawDeleteToRequest(req)
	})
	if err != nil {
		return &pb.RawDeleteResponse{
			CommitIndex: uint64(0),
			Success:     false,
		}, projectPublicGRPCMutationError(err)
	}
	if res == nil || res.CommitIndex == 0 {
		return &pb.RawDeleteResponse{Success: false}, projectPublicGRPCMutationError(kv.ErrTransactionOutcomeUnknown)
	}

	return &pb.RawDeleteResponse{
		CommitIndex: res.CommitIndex,
		Success:     true,
	}, nil
}

func (r *GRPCServer) PreWrite(ctx context.Context, req *pb.PreWriteRequest) (*pb.PreCommitResponse, error) {
	return nil, kv.ErrNotImplemented
}

func (r *GRPCServer) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	return nil, kv.ErrNotImplemented
}

func (r *GRPCServer) Rollback(ctx context.Context, req *pb.RollbackRequest) (*pb.RollbackResponse, error) {
	return nil, kv.ErrNotImplemented
}

func (r *GRPCServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if err := validatePublicMutationKey(req.GetKey()); err != nil {
		return nil, err
	}
	reqs, err := r.grpcTranscoder.TransactionalPutToRequests(req)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	if r.log.Enabled(ctx, slog.LevelInfo) {
		r.log.InfoContext(ctx, "Put", slog.Any("reqs", reqs))
	}

	res, err := r.coordinator.Dispatch(ctx, reqs)
	if err != nil {
		return &pb.PutResponse{
			CommitIndex: uint64(0),
		}, projectPublicGRPCMutationError(err)
	}

	return &pb.PutResponse{
		CommitIndex: res.CommitIndex,
		Success:     true,
	}, nil
}

func (r *GRPCServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()
	if err := r.requireReadReady(); err != nil {
		return nil, errors.WithStack(err)
	}
	h := murmur3.New64()
	if _, err := h.Write(req.Key); err != nil {
		return nil, errors.WithStack(err)
	}

	snapshot, err := readRequest.Latest(ctx, "grpc get", req.GetKey())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if req.GetNeedCommitTs() {
		record, err := readRequest.GetVersion(ctx, snapshot, req.GetKey())
		r.observeGRPCPointRead(ctx, req.GetKey(), 0)
		if errors.Is(err, store.ErrKeyNotFound) {
			return &pb.GetResponse{Version: &pb.GetResponse_Missing{Missing: true}}, nil
		}
		if err := versionedGetError(record, err); err != nil {
			return nil, err
		}
		return versionedGetResponse(record), nil
	}

	v, err := readRequest.Get(ctx, snapshot, req.Key)
	r.observeGRPCPointRead(ctx, req.GetKey(), 0)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrKeyNotFound):
			return &pb.GetResponse{Value: nil}, nil
		default:
			return nil, errors.WithStack(err)
		}
	}
	r.logGet(ctx, req.Key, v)

	return &pb.GetResponse{
		Value: v,
	}, nil
}

func (r *GRPCServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := validatePublicMutationKey(req.GetKey()); err != nil {
		return nil, err
	}
	reqs, err := r.grpcTranscoder.TransactionalDeleteToRequests(req)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	if r.log.Enabled(ctx, slog.LevelInfo) {
		r.log.InfoContext(ctx, "Delete", slog.Any("reqs", reqs))
	}

	res, err := r.coordinator.Dispatch(ctx, reqs)
	if err != nil {
		return &pb.DeleteResponse{
			CommitIndex: uint64(0),
		}, projectPublicGRPCMutationError(err)
	}

	return &pb.DeleteResponse{
		CommitIndex: res.CommitIndex,
		Success:     true,
	}, nil
}

func (r *GRPCServer) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()
	if err := r.requireReadReady(); err != nil {
		return nil, errors.WithStack(err)
	}
	limit, err := internal.Uint64ToInt(req.Limit)
	if err != nil {
		return &pb.ScanResponse{
			Kv: nil,
		}, errors.WithStack(err)
	}
	limit, err = grpcScanLimit(limit)
	if err != nil {
		return &pb.ScanResponse{
			Kv: nil,
		}, err
	}
	snapshot, err := readRequest.Latest(ctx, "grpc scan")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	res, err := readRequest.Scan(ctx, snapshot, req.StartKey, req.EndKey, limit)
	if err != nil {
		r.markGRPCScanRead(0, req.GetStartKey(), req.GetEndKey(), nil)
		return &pb.ScanResponse{
			Kv: nil,
		}, errors.WithStack(err)
	}
	r.markGRPCScanRead(0, req.GetStartKey(), req.GetEndKey(), storeKeysFromKVPairs(res))

	if r.log.Enabled(ctx, slog.LevelInfo) {
		r.log.InfoContext(ctx, "Scan",
			slog.String("startKey", string(req.StartKey)),
			slog.String("endKey", string(req.EndKey)),
			slog.Uint64("limit", req.Limit),
		)
	}

	var kvs []*pb.Kv
	for _, v := range res {
		kvs = append(kvs, &pb.Kv{
			Key:   v.Key,
			Value: v.Value,
		})
	}

	return &pb.ScanResponse{
		Kv: kvs,
	}, nil
}

// Explicit timestamps remain historical reads. Only timestamp-free requests
// acquire a fresh snapshot, and explicit physical groups must fence that group.
func (r *GRPCServer) beginLatestReadSnapshot(ctx context.Context, groupID uint64, key []byte) (uint64, error) {
	if groupID != 0 {
		if request, ok := kv.ReadRequestFromContext(ctx); ok {
			snapshot, err := request.LatestTargets(ctx, "grpc group read", []kv.ReadFenceTarget{{GroupID: groupID, Key: key}})
			return snapshot.Timestamp(), err
		}
	}
	if groupID != 0 {
		reader, ok := r.store.(rawGroupCommitFloorReader)
		if !ok {
			return 0, errors.New("latest raw read requires a group-aware fence")
		}
		ts, err := reader.GroupCommittedTimestampFloor(ctx, groupID)
		return max(ts, 1), errors.WithStack(err)
	}
	var keys [][]byte
	if key != nil {
		keys = [][]byte{key}
	}
	stamp, err := beginFencedReadSnapshot(ctx, r.coordinator, r.store, "grpc latest read", keys...)
	return stamp.Timestamp(), err
}

func resolveRawReadSnapshot(ctx context.Context, request *kv.ReadRequest, requested, groupID uint64, key []byte) (kv.ReadSnapshot, error) {
	if requested != 0 {
		snapshot, err := request.Historical(ctx, requested)
		return snapshot, errors.WithStack(err)
	}
	if groupID != 0 {
		snapshot, err := request.LatestTargets(ctx, "grpc group read", []kv.ReadFenceTarget{{GroupID: groupID, Key: key}})
		return snapshot, errors.WithStack(err)
	}
	var keys [][]byte
	if key != nil {
		keys = [][]byte{key}
	}
	snapshot, err := request.Latest(ctx, "grpc latest read", keys...)
	return snapshot, errors.WithStack(err)
}

func WithGRPCActiveTimestampTracker(tracker *kv.ActiveTimestampTracker) GRPCServerOption {
	return func(server *GRPCServer) { server.readTracker = tracker }
}
