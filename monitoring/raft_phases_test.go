package monitoring

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestRaftPhases(t *testing.T) {
	reg := prometheus.NewRegistry()
	obs := newRaftPhases(reg)
	obs.ReadIndex(1)
	obs.AppliedWait(2)
	obs.PipelineApply(3)
	obs.WALReadback(4)
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	got := map[string]float64{}
	for _, m := range families[0].GetMetric() {
		require.Len(t, m.GetLabel(), 1)
		require.Equal(t, uint64(1), m.GetHistogram().GetSampleCount())
		got[m.GetLabel()[0].GetValue()] = m.GetHistogram().GetSampleSum()
	}
	require.Equal(t, map[string]float64{"read_index": 1, "applied_wait": 2, "pipeline_apply": 3, "wal_readback": 4}, got)
}
