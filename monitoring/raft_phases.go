package monitoring

import (
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	phaseFirstSeconds = 1e-5
	phaseFactor       = 2
	phaseBuckets      = 21
)

func newRaftPhases(reg prometheus.Registerer) raftengine.PhaseObservers {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "elastickv_raft_phase_duration_seconds",
		Help:    "Node-wide Raft phase duration per completed phase. Read phases count individual requests and include queueing. Apply and WAL phases count worker operations.",
		Buckets: prometheus.ExponentialBuckets(phaseFirstSeconds, phaseFactor, phaseBuckets),
	}, []string{"phase"})
	reg.MustRegister(h)
	return raftengine.PhaseObservers{
		ReadIndex:     h.WithLabelValues("read_index").Observe,
		AppliedWait:   h.WithLabelValues("applied_wait").Observe,
		PipelineApply: h.WithLabelValues("pipeline_apply").Observe,
		WALReadback:   h.WithLabelValues("wal_readback").Observe,
	}
}

// RaftPhases returns the pre-bound node observers for all groups.
func (r *Registry) RaftPhases() raftengine.PhaseObservers {
	if r == nil {
		return raftengine.PhaseObservers{}
	}
	return r.raftPhases
}
