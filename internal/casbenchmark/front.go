// Package casbenchmark is an experimental frontend, not a production service.
// Only the explicit benchmark overlay registers it with a server.
package casbenchmark

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/casbenchmark/meter"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const Service = "benchmark.FencedOnePhase"
const Prefix = "/" + Service + "/"
const ClientHeader = "bench-client"
const HandleHeader = "bench-handle"
const pinTTL = 5 * time.Second
const maxPins = 4096

type pin struct {
	client, key string
	stamp       kv.ReadTimestamp
	version     uint64
	created     time.Time
	release     func()
	timer       *time.Timer
}

type Frontend struct {
	coord   kv.Coordinator
	store   store.MVCCStore
	tracker *kv.ActiveTimestampTracker
	admit   adapter.RequestAdmission
	mu      sync.Mutex
	next    uint64
	pins    map[string]*pin
}

func Register(server *grpc.Server, st store.MVCCStore, coord kv.Coordinator, tracker *kv.ActiveTimestampTracker, admit adapter.RequestAdmission) {
	f := &Frontend{coord: coord, store: st, tracker: tracker, admit: admit, pins: make(map[string]*pin)}
	server.RegisterService(&grpc.ServiceDesc{ServiceName: Service, HandlerType: (*interface{})(nil), Methods: []grpc.MethodDesc{
		method("Fresh", f.fresh), method("Acquire", f.acquire), method("Commit", f.commit), method("Cancel", f.cancel),
		{MethodName: "Window", Handler: f.window},
		{MethodName: "Seed", Handler: f.seed},
	}}, f)
}

func header(ctx context.Context, key string) string {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(key)
	if len(values) == 1 {
		return values[0]
	}
	return ""
}

func method(name string, call func(context.Context, *pb.CompareAndSwapRequest) (any, error)) grpc.MethodDesc {
	fullMethod := Prefix + name
	return grpc.MethodDesc{MethodName: name, Handler: func(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		req := new(pb.CompareAndSwapRequest)
		if err := decode(req); err != nil {
			return nil, errors.WithStack(err)
		}
		front, ok := server.(*Frontend)
		if !ok {
			return nil, errors.WithStack(status.Error(codes.Internal, "invalid benchmark frontend"))
		}
		next := func(ctx context.Context, _ any) (any, error) {
			if err := validateRequest(name, req); err != nil {
				return nil, err
			}
			return front.owned(ctx, func(owned context.Context) (any, error) { return call(owned, req) })
		}
		if interceptor == nil {
			return next(ctx, req)
		}
		return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: server, FullMethod: fullMethod}, next)
	}}
}

const maxKeyBytes = 256
const maxValueBytes = 16 * 1024

func validateRequest(name string, req *pb.CompareAndSwapRequest) error {
	if !strings.HasPrefix(string(req.Key), "bench1535/") {
		return errors.WithStack(status.Error(codes.InvalidArgument, "benchmark key prefix required"))
	}
	if len(req.Key) > maxKeyBytes || len(req.Value) > maxValueBytes {
		return errors.WithStack(status.Error(codes.InvalidArgument, "benchmark payload limit exceeded"))
	}
	if name != "Acquire" && req.ExpectedCommitTs == 0 {
		return errors.WithStack(status.Error(codes.InvalidArgument, "positive expected version required"))
	}
	return nil
}

func (f *Frontend) owned(ctx context.Context, call func(context.Context) (any, error)) (any, error) {
	if f.admit == nil {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "benchmark requires protected runtime"))
	}
	owner, err := f.admit(ctx)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if owner == nil {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "benchmark ownership missing"))
	}
	defer owner.CancelAndJoin()
	if owner.Context() == nil {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "benchmark ownership context missing"))
	}
	response, err := call(owner.Context())
	if err = owner.Finish(err); err != nil {
		return nil, errors.WithStack(err)
	}
	return response, nil
}

func (f *Frontend) read(ctx context.Context, key []byte, visit func(store.VersionedValue, kv.ReadTimestamp) error) error {
	meter.Count("control_fenced_reads", 1)
	r := kv.NewReadRequest(ctx, f.coord, f.store, f.tracker)
	defer r.Close()
	snapshot, err := r.Latest(r.Context(), "benchmark fenced 1PC", key)
	if err != nil {
		return errors.WithStack(err)
	}
	v, err := r.GetVersion(r.Context(), snapshot, key)
	if err != nil {
		return errors.WithStack(err)
	}
	return visit(v, snapshot.TransactionTimestamp())
}

func mismatch() *pb.CompareAndSwapResponse {
	return &pb.CompareAndSwapResponse{Result: &pb.CompareAndSwapResponse_Mismatch{Mismatch: true}}
}

func (f *Frontend) submit(ctx context.Context, req *pb.CompareAndSwapRequest, stamp kv.ReadTimestamp) (any, error) {
	reply, err := kv.DispatchWithLeaderIssuedCommitTS(stamp.WithDispatchVoucher(ctx), f.coord, &kv.OperationGroup[kv.OP]{
		IsTxn: true, StartTS: stamp.Timestamp(), ReadKeys: [][]byte{req.Key},
		Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: req.Key, Value: req.Value}},
	})
	if err != nil {
		return nil, submissionError(err)
	}
	if reply == nil || reply.CommitTS <= req.ExpectedCommitTs {
		return nil, errors.WithStack(status.Error(codes.Unknown, "missing 1PC commit proof"))
	}
	return &pb.CompareAndSwapResponse{Result: &pb.CompareAndSwapResponse_NewCommitTs{NewCommitTs: reply.CommitTS}}, nil
}

func submissionError(err error) error {
	if errors.Is(err, kv.ErrTransactionOutcomeUnknown) {
		return errors.WithStack(status.Error(codes.Unknown, "1PC submission outcome unknown"))
	}
	if kv.IsCertifiedOnePhaseConflict(err) && (errors.Is(err, store.ErrWriteConflict) || errors.Is(err, kv.ErrTxnLocked)) {
		return errors.WithStack(status.Error(codes.Aborted, "1PC rejected"))
	}
	return errors.WithStack(status.Error(codes.Unknown, "unproven 1PC submission outcome"))
}

func (f *Frontend) fresh(ctx context.Context, req *pb.CompareAndSwapRequest) (any, error) {
	var response any
	err := f.read(ctx, req.Key, func(value store.VersionedValue, ts kv.ReadTimestamp) error {
		if value.TS != req.ExpectedCommitTs {
			response = mismatch()
			return nil
		}
		var err error
		response, err = f.submit(ctx, req, ts)
		return err
	})
	return response, errors.WithStack(err)
}

func (f *Frontend) acquire(ctx context.Context, req *pb.CompareAndSwapRequest) (any, error) {
	response := new(pb.GetResponse)
	err := f.read(ctx, req.Key, func(value store.VersionedValue, stamp kv.ReadTimestamp) error {
		response.Value, response.Version = value.Value, &pb.GetResponse_CommitTs{CommitTs: value.TS}
		if req.ExpectedCommitTs != 0 && req.ExpectedCommitTs != value.TS {
			return nil
		}
		client := header(ctx, ClientHeader)
		if client == "" {
			return errors.WithStack(status.Error(codes.InvalidArgument, "missing benchmark client"))
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.pins) >= maxPins {
			return errors.WithStack(status.Error(codes.ResourceExhausted, "benchmark handle limit reached"))
		}
		f.next++
		id := strconv.FormatUint(f.next, 10)
		p := &pin{client: client, key: string(req.Key), stamp: stamp, version: value.TS, created: time.Now(), release: f.tracker.Pin(stamp.Timestamp()).Release}
		p.timer = time.AfterFunc(pinTTL, func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.pins[id] == p {
				f.release(id, p)
				meter.Count("handle_expirations", 1)
			}
		})
		f.pins[id] = p
		if err := grpc.SetHeader(ctx, metadata.Pairs(HandleHeader, id)); err != nil {
			f.release(id, p)
			return errors.WithStack(err)
		}
		return nil
	})
	return response, errors.WithStack(err)
}

func (f *Frontend) release(id string, p *pin) {
	delete(f.pins, id)
	p.timer.Stop()
	finishPin(p)
}

func finishPin(p *pin) {
	p.release()
	if elapsed := time.Since(p.created).Nanoseconds(); elapsed > 0 {
		meter.Count("handle_pin_ns", uint64(elapsed))
	}
}

func (f *Frontend) take(ctx context.Context, req *pb.CompareAndSwapRequest) (*pin, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := header(ctx, HandleHeader)
	p := f.pins[id]
	if p == nil || p.client != header(ctx, ClientHeader) || p.key != string(req.Key) || p.version != req.ExpectedCommitTs {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "invalid benchmark handle"))
	}
	delete(f.pins, id)
	p.timer.Stop()
	if time.Since(p.created) >= pinTTL {
		finishPin(p)
		meter.Count("handle_expirations", 1)
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "expired benchmark handle"))
	}
	return p, nil
}

func (f *Frontend) commit(ctx context.Context, req *pb.CompareAndSwapRequest) (any, error) {
	p, err := f.take(ctx, req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer finishPin(p)
	return f.submit(ctx, req, p.stamp)
}

func (f *Frontend) cancel(ctx context.Context, req *pb.CompareAndSwapRequest) (any, error) {
	p, err := f.take(ctx, req)
	if err == nil {
		finishPin(p)
	}
	return &pb.CompareAndSwapResponse{}, errors.WithStack(err)
}

func (f *Frontend) window(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	req := new(wrapperspb.StringValue)
	if err := decode(req); err != nil {
		return nil, errors.WithStack(err)
	}
	next := func(ctx context.Context, _ any) (any, error) {
		return f.owned(ctx, func(context.Context) (any, error) {
			result, err := windowResult(req.Value)
			if err != nil {
				return nil, err
			}
			body, err := json.Marshal(result)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			return wrapperspb.Bytes(body), nil
		})
	}
	if interceptor == nil {
		return next(ctx, req)
	}
	return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: server, FullMethod: Prefix + "Window"}, next)
}

func windowResult(action string) (meter.Result, error) {
	if action == "idle" {
		return meter.Result{InFlight: meter.InFlight()}, nil
	}
	var result meter.Result
	var ok bool
	if name, begin := strings.CutPrefix(action, "begin:"); begin {
		ok = meter.Begin(name)
	} else if name, end := strings.CutPrefix(action, "end:"); end {
		result, ok = meter.End(name)
	}
	if !ok {
		return result, errors.WithStack(status.Error(codes.FailedPrecondition, "invalid benchmark window transition"))
	}
	return result, nil
}
