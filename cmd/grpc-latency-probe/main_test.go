package main

import (
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestOnlyExplicitTransactionalNoncommitIsCounted(t *testing.T) {
	cases := []struct {
		name   string
		op     string
		code   codes.Code
		domain string
		reason string
		want   string
	}{
		{"proven Put noncommit", putOp, codes.Aborted, "elastickv.public.grpc", "PROVEN_NONCOMMIT", noncommit},
		{"different domain", putOp, codes.Aborted, "other", "PROVEN_NONCOMMIT", "error"},
		{"ambiguous write", putOp, codes.Unknown, "elastickv.public.grpc", "INDETERMINATE", "error"},
		{"wrong status code", putOp, codes.Unknown, "elastickv.public.grpc", "PROVEN_NONCOMMIT", "error"},
		{"different operation", rawPutOp, codes.Aborted, "elastickv.public.grpc", "PROVEN_NONCOMMIT", "error"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			st, err := status.New(tt.code, "response").WithDetails(&errdetails.ErrorInfo{
				Domain: tt.domain, Reason: tt.reason,
			})
			require.NoError(t, err)
			got, failure := sampleOutcome(tt.op, st.Err())
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.want == "error", failure != nil)
		})
	}
}

type fixtureScan struct {
	pb.RawKVClient
	rows []*pb.RawKVPair
}

func (f fixtureScan) RawScanAt(context.Context, *pb.RawScanAtRequest, ...grpc.CallOption) (*pb.RawScanAtResponse, error) {
	return &pb.RawScanAtResponse{Kv: f.rows, HasNext: proto.Bool(false)}, nil
}

func TestScanVerificationRejectsUnexpectedNoncommitKey(t *testing.T) {
	prefix := "perf-grpc/writes/healthy/leader/Put/"
	first := &pb.RawKVPair{Key: keyAt(prefix, 0), Value: valueAt(0)}
	rejected := &pb.RawKVPair{Key: keyAt(prefix, 1), Value: valueAt(1)}
	last := &pb.RawKVPair{Key: keyAt(prefix, 2), Value: valueAt(2)}
	accepted := []int{0, 2}
	p := probe{raw: fixtureScan{rows: []*pb.RawKVPair{first, last}}}
	_, err := p.rawPage(prefix, 0, len(accepted), accepted)
	require.NoError(t, err)
	p.raw = fixtureScan{rows: []*pb.RawKVPair{first, rejected, last}}
	_, err = p.rawPage(prefix, 0, len(accepted), accepted)
	require.Error(t, err)
}
