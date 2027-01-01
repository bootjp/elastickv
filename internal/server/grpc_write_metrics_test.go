package server

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/monitoring"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGRPCWriteAndQuorumAcknowledgementMetrics(t *testing.T) {
	registry := monitoring.NewRegistry("test", "127.0.0.1")
	intercept := observeGRPCWrite(registry.ObserveGRPCWrite)
	handler := func(context.Context, any) (any, error) {
		return nil, status.Error(codes.Aborted, "test write rejected")
	}
	_, err := intercept(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: pb.TransactionalKV_Put_FullMethodName}, handler)
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = intercept(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: pb.TransactionalKV_Get_FullMethodName}, handler)
	require.Equal(t, codes.Aborted, status.Code(err))
	registry.RaftPhases().QuorumWriteAcknowledged()

	families, err := registry.Gatherer().Gather()
	require.NoError(t, err)
	var observedWrite, observedAcknowledgement bool
	for _, family := range families {
		switch family.GetName() {
		case "elastickv_grpc_write_duration_seconds":
			require.Len(t, family.Metric, 1)
			metric := family.Metric[0]
			require.EqualValues(t, 1, metric.GetHistogram().GetSampleCount())
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			require.Equal(t, pb.TransactionalKV_Put_FullMethodName, labels["method"])
			require.Equal(t, codes.Aborted.String(), labels["code"])
			observedWrite = true
		case "elastickv_raft_quorum_write_acknowledgements_total":
			require.Len(t, family.Metric, 1)
			require.EqualValues(t, 1, family.Metric[0].GetCounter().GetValue())
			observedAcknowledgement = true
		}
	}
	require.True(t, observedWrite)
	require.True(t, observedAcknowledgement)
}
