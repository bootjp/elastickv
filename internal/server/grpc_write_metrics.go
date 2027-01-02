package server

import (
	"context"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func observeGRPCWrite(observe func(method, code string, seconds float64)) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case pb.RawKV_RawPut_FullMethodName, pb.RawKV_RawDelete_FullMethodName,
			pb.TransactionalKV_Put_FullMethodName, pb.TransactionalKV_Delete_FullMethodName:
			start := time.Now()
			result, err := handler(ctx, request)
			observe(info.FullMethod, status.Code(err).String(), time.Since(start).Seconds())
			return result, err
		default:
			return handler(ctx, request)
		}
	}
}
