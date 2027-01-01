package monitoring

import "github.com/prometheus/client_golang/prometheus"

func newGRPCWriteDuration(reg prometheus.Registerer) *prometheus.HistogramVec {
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "elastickv_grpc_write_duration_seconds",
		Help:    "Server handling time for gRPC point write calls by RPC method and gRPC status.",
		Buckets: prometheus.ExponentialBuckets(phaseFirstSeconds, phaseFactor, phaseBuckets),
	}, []string{"method", "code"})
	reg.MustRegister(histogram)
	return histogram
}

// ObserveGRPCWrite records the server duration of a point-write call.
func (r *Registry) ObserveGRPCWrite(method, code string, seconds float64) {
	if r != nil {
		r.grpcWriteDuration.WithLabelValues(method, code).Observe(seconds)
	}
}
