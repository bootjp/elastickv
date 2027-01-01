package monitoring

import (
	"context"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func newGRPCWriteDuration(reg prometheus.Registerer) *prometheus.HistogramVec {
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "elastickv_grpc_write_duration_seconds",
		Help:    "Server handling time for gRPC point write calls by RPC method and gRPC status.",
		Buckets: prometheus.ExponentialBuckets(phaseFirstSeconds, phaseFactor, phaseBuckets),
	}, []string{"method", "code"})
	reg.MustRegister(histogram)
	return histogram
}

// ObserveGRPCWrite records the handler duration for the point-write RPCs.
func (r *Registry) ObserveGRPCWrite(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if r == nil {
		return handler(ctx, request)
	}
	switch info.FullMethod {
	case pb.RawKV_RawPut_FullMethodName, pb.RawKV_RawDelete_FullMethodName,
		pb.TransactionalKV_Put_FullMethodName, pb.TransactionalKV_Delete_FullMethodName:
		start := time.Now()
		result, err := handler(ctx, request)
		r.grpcWriteDuration.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
		return result, err
	default:
		return handler(ctx, request)
	}
}
