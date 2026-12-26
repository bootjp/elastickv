package adapter

import (
	"bytes"
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/tidwall/redcon"
	"google.golang.org/protobuf/proto"
)

// Measure the plan, authorization, wire codecs and RESP result in isolation.
// This benchmark excludes the network, consensus and storage latency.
func BenchmarkRedisComputeGETCodec(b *testing.B) {
	value := bytes.Repeat([]byte{'v'}, 128)
	encoded := encodeRedisStr(value, nil)
	expected := redcon.AppendBulk(nil, value)
	policy, err := NewComputeReadPolicy("cache:")
	if err != nil {
		b.Fatal(err)
	}
	args := [][]byte{[]byte("GET"), []byte("cache:bench")}
	var requestBytes, replyBytes int
	client := computeCall(func(ctx context.Context, req *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error) {
		wire, err := proto.Marshal(req)
		if err != nil {
			return nil, err
		}
		requestBytes = len(wire)
		var incoming pb.ComputeReadRequest
		if err := proto.Unmarshal(wire, &incoming); err != nil {
			return nil, err
		}
		if err := policy.authorize(&incoming); err != nil {
			return nil, err
		}
		reply := &pb.ComputeReadResponse{Version: incoming.Version, UnixMillis: 1, Results: []*pb.ComputeResult{{}, {Found: true, Values: [][]byte{encoded}}}}
		wire, err = proto.Marshal(reply)
		if err != nil {
			return nil, err
		}
		replyBytes = len(wire)
		var decoded pb.ComputeReadResponse
		return &decoded, proto.Unmarshal(wire, &decoded)
	})
	b.ReportAllocs()
	for b.Loop() {
		if reply := RedisComputeCommand(b.Context(), client, args); !bytes.Equal(reply, expected) {
			b.Fatalf("unexpected GET: %q", reply)
		}
	}
	b.ReportMetric(float64(requestBytes), "request-B/op")
	b.ReportMetric(float64(replyBytes), "response-B/op")
}
