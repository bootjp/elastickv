package kv

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestQuorumWriteRequiresExactDurableApply(t *testing.T) {
	t.Setenv("ELASTICKV_FSM_SYNC_MODE", "sync")
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := newKVFSMWithHLC(st, NewHLC())
	payload, err := proto.Marshal(&pb.Request{
		Ts:        10,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("value")}},
	})
	require.NoError(t, err)
	entry := append([]byte{raftEncodeSingle}, payload...)
	const index = 6
	fsm.SetApplyIndex(index)
	require.NoError(t, fsm.SetDurableAppliedIndex(index-1))
	require.False(t, fsm.CanShareQuorumWriteSuccess(entry), "a previous entry's durable marker cannot certify this entry")
	require.Nil(t, fsm.Apply(entry))
	require.True(t, fsm.CanShareQuorumWriteSuccess(entry), "ordinary MVCC apply must persist this entry's marker")
}

func TestQuorumWriteRejectsIneligibleEvidence(t *testing.T) {
	pointPut := func() *pb.Request {
		return &pb.Request{
			Ts:        10,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("value")}},
		}
	}
	for _, tc := range []struct {
		name   string
		mode   string
		frame  byte
		change func(*pb.Request) proto.Message
	}{
		{"nosync", "nosync", raftEncodeSingle, func(req *pb.Request) proto.Message { return req }},
		{"prepare", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.Phase = pb.Phase_PREPARE
			return req
		}},
		{"timestamp binding", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.TimestampBindingOperationId = []byte("operation")
			return req
		}},
		{"fixed catalog version", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.Mutations[0].Key = distribution.CatalogVersionKey()
			return req
		}},
		{"fixed catalog route", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: distribution.CatalogRouteKey(1)})
			return req
		}},
		{"fixed catalog split job", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: distribution.CatalogSplitJobKey(1)})
			return req
		}},
		{"mixed mutations", "sync", raftEncodeSingle, func(req *pb.Request) proto.Message {
			req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_DEL_PREFIX, Key: []byte("prefix")})
			return req
		}},
		{"mixed batch", "sync", raftEncodeBatch, func(req *pb.Request) proto.Message {
			return &pb.RaftCommand{Requests: []*pb.Request{req, {
				Ts:        11,
				Mutations: []*pb.Mutation{{Op: pb.Op_DEL_PREFIX, Key: []byte("prefix")}},
			}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ELASTICKV_FSM_SYNC_MODE", tc.mode)
			st, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			syncMode, ok := st.(interface{ FSMApplySyncModeLabel() string })
			require.True(t, ok)
			require.Equal(t, tc.mode, syncMode.FSMApplySyncModeLabel())
			fsm := newKVFSMWithHLC(st, NewHLC())
			const index = 6
			fsm.SetApplyIndex(index)
			payload, err := proto.Marshal(pointPut())
			require.NoError(t, err)
			require.Nil(t, fsm.Apply(append([]byte{raftEncodeSingle}, payload...)))
			applied, found, err := fsm.LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, found)
			require.EqualValues(t, index, applied)

			payload, err = proto.Marshal(tc.change(pointPut()))
			require.NoError(t, err)
			require.False(t, fsm.CanShareQuorumWriteSuccess(append([]byte{tc.frame}, payload...)))
		})
	}
}
