package kv

import (
	"bytes"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/protobuf/proto"
)

func appendClassifierBenchmarkFrame(b *testing.B, request *pb.Request) []byte {
	b.Helper()
	frame, err := marshalRaftCommand([]*pb.Request{request})
	if err != nil {
		b.Fatal(err)
	}
	return frame
}

func BenchmarkIsAppendBatchPayload(b *testing.B) {
	fresh := freshAppendPut()
	fresh.Mutations[1].Value = bytes.Repeat([]byte("v"), 1024)
	small := appendClassifierBenchmarkFrame(b, fresh)
	large := proto.CloneOf(fresh)
	large.Mutations[1].Value = make([]byte, maxProposalTurnPayloadSize)
	oversize := appendClassifierBenchmarkFrame(b, large)
	valueSize := len(large.Mutations[1].Value) - (len(oversize) - maxProposalTurnPayloadSize)
	large.Mutations[1].Value = large.Mutations[1].Value[:valueSize]
	maximum := appendClassifierBenchmarkFrame(b, large)
	if len(maximum) != maxProposalTurnPayloadSize {
		b.Fatalf("maximum frame has %d bytes", len(maximum))
	}
	plain := proto.CloneOf(fresh)
	plain.ReadKeys = nil
	cas := casApplyRequest(15, 20, 10, "key", string(bytes.Repeat([]byte("v"), 1024)))
	for _, tc := range []struct {
		name    string
		payload []byte
		want    bool
	}{
		{"fresh-value-1KiB", small, true},
		{"fresh-frame-128KiB", maximum, true},
		{"existing-CAS-value-1KiB", appendClassifierBenchmarkFrame(b, cas), true},
		{"plain-PUT-fallback", appendClassifierBenchmarkFrame(b, plain), false},
		{"control-fallback", EncodeCommitTSFenceActivation(), false},
		{"truncated-fallback", small[:len(small)-1], false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var f *kvFSM
			if got := f.IsAppendBatchPayload(tc.payload); got != tc.want {
				b.Fatalf("classification = %t, want %t", got, tc.want)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.payload)))
			for b.Loop() {
				if got := f.IsAppendBatchPayload(tc.payload); got != tc.want {
					b.Fatalf("classification = %t, want %t", got, tc.want)
				}
			}
		})
	}
}
