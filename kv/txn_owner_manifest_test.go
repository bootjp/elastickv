package kv

import (
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func ownerPrepareRequests() map[uint64]*pb.Request {
	reqs := make(map[uint64]*pb.Request)
	for gid, key := range map[uint64]string{1: "a", 2: "z"} {
		meta := TxnMeta{PrimaryKey: []byte("z"), LockTTLms: defaultTxnLockTTLms, CommitTS: 30}
		if gid == 2 {
			meta.PrepareCommitTS = 30
		}
		reqs[gid] = &pb.Request{IsTxn: true, Phase: pb.Phase_PREPARE, Ts: 10,
			Mutations: []*pb.Mutation{
				{Key: txnMetaPrefixBytes, Op: pb.Op_PUT, Value: EncodeTxnMeta(meta)},
				{Key: []byte(key), Op: pb.Op_PUT, Value: []byte("original")},
			}, ReadKeys: [][]byte{[]byte(key)}, ObservedRouteVersion: 4}
	}
	return reqs
}

func TestTxnOwnerManifest(t *testing.T) {
	t.Parallel()
	requests := ownerPrepareRequests()
	owner, err := bindTxnOwner(requests, 2)
	require.NoError(t, err)
	require.NotZero(t, owner)
	other, err := bindTxnOwner(ownerPrepareRequests(), 2)
	require.NoError(t, err)
	require.NotEqual(t, owner, other)
	for gid, r := range requests {
		m, _, err := extractTxnMeta(r.Mutations)
		require.NoError(t, err)
		require.Equal(t, owner, m.Owner)
		require.NoError(t, validateOwnerProjection(gid, r, m))
		r.TimestampAdmissionFloor = 15
		before := proto.CloneOf(r)
		require.NoError(t, validateOwnerProjection(gid, r, m))
		require.True(t, proto.Equal(before, r), "validation must not alter the forwarded frame")
		require.Error(t, validateOwnerProjection(3-gid, r, m))
		require.Error(t, validateOwnerProjection(99, r, m))
	}
	for label, change := range map[string]func(*pb.Request){
		"entire replacement": func(r *pb.Request) { r.Mutations[1].Key = []byte("b"); r.ReadKeys = [][]byte{[]byte("b")} },
		"value":              func(r *pb.Request) { r.Mutations[1].Value = []byte("changed") },
		"read set":           func(r *pb.Request) { r.ReadKeys = nil },
		"route":              func(r *pb.Request) { r.ObservedRouteVersion++ },
		"fence":              func(r *pb.Request) { r.WriteFenceBypassKeys = [][]byte{[]byte("a")} },
		"snapshot":           func(r *pb.Request) { r.Ts++ },
		"nested fields":      func(r *pb.Request) { r.Mutations[1].ProtoReflect().SetUnknown([]byte{0x78, 1}) },
		"unknown":            func(r *pb.Request) { r.ProtoReflect().SetUnknown([]byte{0x78, 1}) },
		"binding":            func(r *pb.Request) { r.TimestampBindingOperationId = make([]byte, 16) },
	} {
		t.Run(label, func(t *testing.T) {
			req := proto.CloneOf(requests[1])
			change(req)
			m, _, err := extractTxnMeta(req.Mutations)
			require.NoError(t, err)
			require.Error(t, validateOwnerProjection(1, req, m))
		})
	}
	_, err = bindTxnOwner(ownerPrepareRequests(), 1)
	require.Error(t, err)
	_, err = bindTxnOwner(ownerPrepareRequests(), 3)
	require.Error(t, err)
}

func BenchmarkTxnOwnerManifest(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		reqs := ownerPrepareRequests()
		if _, err := bindTxnOwner(reqs, 2); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTxnOwnerValidateLargeValue(b *testing.B) {
	reqs := ownerPrepareRequests()
	r := reqs[1]
	r.Mutations[1].Value = make([]byte, 1<<20)
	r.WriteFenceBypassKeys = [][]byte{[]byte("a")}
	_, err := bindTxnOwner(reqs, 2)
	require.NoError(b, err)
	m, _, err := extractTxnMeta(r.Mutations)
	require.NoError(b, err)
	b.ReportAllocs()
	b.SetBytes(int64(len(r.Mutations[1].Value)))
	for b.Loop() {
		if err := validateOwnerProjection(1, r, m); err != nil {
			b.Fatal(err)
		}
	}
}
