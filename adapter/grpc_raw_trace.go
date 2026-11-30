package adapter

import (
	"context"
	"log/slog"

	"github.com/bootjp/elastickv/internal/rawtrace"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/grpc/status"
)

func (r *GRPCServer) rawTraceGroup(key []byte, explicit uint64) uint64 {
	if explicit != 0 {
		return explicit
	}
	if router, ok := r.coordinator.(kv.GroupRoutableCoordinator); ok {
		return router.EngineGroupIDForKey(key)
	}
	return 0
}

func (r *GRPCServer) traceRawPut(ctx context.Context, req *pb.RawPutRequest, response *pb.RawPutResponse, err error) {
	if !rawtrace.Enabled() || req == nil {
		return
	}
	var index uint64
	var ack bool
	if response != nil {
		index, ack = response.GetCommitIndex(), response.GetSuccess()
	}
	r.log.WarnContext(ctx, "raw put trace",
		slog.Uint64("group_id", r.rawTraceGroup(req.GetKey(), 0)),
		slog.String("key_fp", rawtrace.Fingerprint(req.GetKey())),
		slog.String("value_fp", rawtrace.Fingerprint(req.GetValue())),
		slog.Uint64("commit_index", index),
		slog.Bool("ack", ack && err == nil),
		slog.String("grpc_code", status.Code(err).String()),
	)
}

func (r *GRPCServer) traceRawGet(ctx context.Context, req *pb.RawGetRequest, readTS uint64, response *pb.RawGetResponse, err error) {
	if !rawtrace.Enabled() || req == nil {
		return
	}
	var exists bool
	var valueFP string
	if response != nil {
		exists = response.GetExists()
		if exists {
			valueFP = rawtrace.Fingerprint(response.GetValue())
		}
	}
	r.log.WarnContext(ctx, "raw get trace",
		slog.Uint64("group_id", r.rawTraceGroup(req.GetKey(), req.GetGroupId())),
		slog.String("key_fp", rawtrace.Fingerprint(req.GetKey())),
		slog.Uint64("requested_ts", req.GetTs()),
		slog.Uint64("read_ts", readTS),
		slog.Uint64("read_route_version", req.GetReadRouteVersion()),
		slog.Bool("exists", exists),
		slog.String("value_fp", valueFP),
		slog.String("grpc_code", status.Code(err).String()),
	)
}
