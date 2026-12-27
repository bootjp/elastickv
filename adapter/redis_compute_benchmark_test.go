package adapter

import (
	"bytes"
	"context"
	"strings"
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

// Exercise the full bidirectional stream, decision and OCC dispatch. The
// loopback storage fixture uses an in-memory coordinator without consensus.
func BenchmarkRedisComputeWrite(b *testing.B) {
	const key = "cache:benchmark"
	for _, args := range [][][]byte{
		commandArgs("SET", key, strings.Repeat("v", 128)),
		commandArgs("INCR", key),
	} {
		b.Run(string(args[0]), func(b *testing.B) {
			f := writeFixture(b)
			client := RedisComputeClient{Read: f.reader, Write: f.writer}
			ctx := b.Context()
			if reply, closeSession := client.Command(ctx, commandArgs("SET", key, "0")); closeSession || !bytes.Equal(reply, []byte("+OK\r\n")) {
				b.Fatalf("seed failed: %q", reply)
			}
			b.ReportAllocs()
			for b.Loop() {
				reply, closeSession := client.Command(ctx, args)
				if closeSession || len(reply) == 0 || reply[0] == '-' {
					b.Fatalf("write failed: %q", reply)
				}
			}
			b.ReportMetric(float64(f.dispatches.Load()-1)/float64(b.N), "dispatches/op")
		})
	}
}
