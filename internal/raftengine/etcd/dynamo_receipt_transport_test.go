package etcd

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func receiptWireTest(group uint64, raw []byte) []byte {
	if group == 0 {
		return raw
	}
	return append(binary.BigEndian.AppendUint64([]byte("\x00EKVR\x01"), group), raw...)
}

func TestDynamoReceiptTransportVoteAndLogBarrier(t *testing.T) {
	t.Parallel()
	for _, kind := range []raftpb.MessageType{raftpb.MsgPreVote, raftpb.MsgVoteResp, raftpb.MsgApp, raftpb.MsgHeartbeat} {
		t.Run(kind.String(), func(t *testing.T) {
			raw := peerDecoderWire(t, kind, 1, 2)
			// An old peer must reject before it can vote or step an append.
			require.Error(t, proto.Unmarshal(receiptWireTest(7, raw), new(raftpb.Message)))
			for _, group := range []uint64{0, 7, 8} {
				receiver := NewGRPCTransport(nil)
				receiver.protocol.group = 7
				receiver.protocol.required.DynamoReceipts = true
				calls := 0
				receiver.SetHandler(func(_ context.Context, msg raftpb.Message) error {
					require.Equal(t, kind, msg.GetType())
					calls++
					return nil
				})
				req := &pb.EtcdRaftMessage{Message: receiptWireTest(group, raw)}
				_, err := receiver.Send(t.Context(), req)
				streamErr := receiver.SendStream(&testSendStreamServer{messages: []*pb.EtcdRaftMessage{req}})
				if group == 7 {
					require.NoError(t, err)
					require.NoError(t, streamErr)
					require.Equal(t, 2, calls)
				} else {
					require.Error(t, err)
					require.Error(t, streamErr)
					require.Zero(t, calls)
				}
				require.NoError(t, receiver.Close())
			}
		})
	}
}

func TestDynamoReceiptTransportElectionReplyUsesVerifiedAddress(t *testing.T) {
	const group = 7
	endpoint := func() (string, <-chan raftpb.Message) {
		receiver := NewGRPCTransport(nil)
		receiver.protocol = groupProtocol{group: group, required: raftbootstrap.RequiredFeatures{DynamoReceipts: true}}
		t.Cleanup(func() { require.NoError(t, receiver.Close()) })
		replies := make(chan raftpb.Message, 1)
		receiver.SetHandler(func(_ context.Context, message raftpb.Message) error {
			replies <- message
			return nil
		})
		return serveSnapshotUpgradeRPC(t, receiver.Register), replies
	}
	stale, staleReplies := endpoint()
	moved, movedReplies := endpoint()
	sender := NewGRPCTransport([]Peer{{NodeID: 2, ID: "n2", Address: stale}})
	sender.protocol = groupProtocol{group: group, required: raftbootstrap.RequiredFeatures{DynamoReceipts: true}}
	t.Cleanup(func() { require.NoError(t, sender.Close()) })
	var reply raftpb.Message
	require.NoError(t, proto.Unmarshal(peerDecoderWire(t, raftpb.MsgVoteResp, 1, 2), &reply))
	require.NoError(t, sender.dispatchElectionReply(t.Context(), reply, moved))
	require.Empty(t, staleReplies)
	select {
	case received := <-movedReplies:
		require.True(t, proto.Equal(&reply, &received))
	default:
		t.Fatal("verified candidate did not receive the vote response")
	}
}

func TestDynamoReceiptSnapshotHeaders(t *testing.T) {
	t.Parallel()

	raw := peerDecoderWire(t, raftpb.MsgSnap, 1, 2)
	var msg raftpb.Message
	require.NoError(t, proto.Unmarshal(raw, &msg))
	msg.Snapshot.Data = []byte("payload")

	for _, group := range []uint64{0, 7} {
		tx := &GRPCTransport{}
		tx.protocol.group = group
		tx.protocol.required.DynamoReceipts = group != 0
		want := receiptWireTest(group, raw)

		streamed, err := tx.snapshotMessageHeader(msg)
		require.NoError(t, err)
		require.Equal(t, want, streamed)

		buffered, payload, err := tx.splitSnapshotMessage(msg)
		require.NoError(t, err)
		require.Equal(t, want, buffered)
		require.Equal(t, []byte("payload"), payload)
		require.Equal(t, []byte("payload"), msg.Snapshot.Data)
	}
}

func TestDynamoReceiptTransportPrejoinSnapshot(t *testing.T) {
	t.Parallel()
	raw := peerDecoderWire(t, raftpb.MsgSnap, 1, 2)
	for _, routes := range []bool{false, true} {
		for _, group := range []uint64{0, 7, 8} {
			receiver := NewGRPCTransport(nil)
			receiver.protocol.group = 7
			receiver.protocol.required.DynamoReceipts = true
			receiver.setSnapshotRoutesRequired(routes)
			preflights := 0
			receiver.SetSnapshotPreflight(func(_ context.Context, _ raftpb.Message) error {
				preflights++
				return context.Canceled
			})
			stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{
				{Metadata: receiptWireTest(group, raw)},
				{Chunk: []byte("do not stage"), Final: true},
			}}
			var err error
			if routes {
				err = receiver.SendSnapshotWithRoutes(stream)
			} else {
				err = receiver.SendSnapshot(stream)
			}
			require.Error(t, err)
			if group == 7 {
				require.Equal(t, 1, preflights)
			} else {
				require.Zero(t, preflights)
			}
			require.Equal(t, 1, stream.index)
			require.NoError(t, receiver.Close())
		}
	}
}

func TestDynamoReceiptPeerSessionDecoder(t *testing.T) {
	t.Parallel()
	raw := peerDecoderWire(t, raftpb.MsgApp, 1, 2)
	learner := func(uint64) bool { return false }
	m, err := peerDecodeRoute(7, receiptWireTest(7, raw), false, learner)
	require.NoError(t, err)
	require.Equal(t, uint64(1), m.From)
	for _, msg := range [][]byte{
		receiptWireTest(9, raw),
		receiptWireTest(7, receiptWireTest(7, raw)),
		receiptWireTest(7, append(raw, raw...)),
		receiptWireTest(7, nil),
	} {
		_, err = peerDecodeRoute(7, msg, false, learner)
		require.Error(t, err)
	}
}

func TestTxnOwnerPeerSessionRouting(t *testing.T) {
	t.Parallel()
	for _, kind := range []raftpb.MessageType{raftpb.MsgApp, raftpb.MsgSnap} {
		original := peerDecoderWire(t, kind, 1, 2)
		for _, version := range []byte{1, 2, 3} {
			wire := receiptWireTest(7, original)
			wire[5] = version
			snapshot := kind == raftpb.MsgSnap
			m, err := peerRouteHeader(7, wire, snapshot)
			require.NoError(t, err)
			require.Equal(t, kind, m.GetType())
			_, err = peerRouteHeader(8, wire, snapshot)
			require.Error(t, err)
			_, err = peerRouteHeader(7, receiptWireTest(7, wire), snapshot)
			require.Error(t, err)
			wire[5] = 4
			_, err = peerRouteHeader(7, wire, snapshot)
			require.Error(t, err)
		}
	}
}

func TestTxnOwnerWireRequiresExactGroupAndMode(t *testing.T) {
	t.Parallel()
	mk := func(mode byte, group uint64) groupProtocol {
		wire := groupProtocol{group: group}
		wire.required.DynamoReceipts = mode&1 != 0
		wire.required.TxnOwners = mode&2 != 0
		return wire
	}
	for sender := byte(0); sender <= 3; sender++ {
		src := mk(sender, 7)
		for _, kind := range []raftpb.MessageType{raftpb.MsgApp, raftpb.MsgSnap, raftpb.MsgVote} {
			raw := peerDecoderWire(t, kind, 1, 2)
			var msg raftpb.Message
			require.NoError(t, proto.Unmarshal(raw, &msg))
			packet, err := marshalRaftMessage(src, &msg)
			require.NoError(t, err)
			if sender == 0 {
				require.Equal(t, raw, packet)
			} else {
				want := receiptWireTest(7, raw)
				want[5] = sender
				require.Equal(t, want, packet)
				require.Error(t, proto.Unmarshal(packet, new(raftpb.Message)))
			}
			if kind == raftpb.MsgSnap {
				tx := &GRPCTransport{protocol: src}
				msg.Snapshot.Data = []byte("payload")
				header, err := tx.snapshotMessageHeader(msg)
				require.NoError(t, err)
				require.Equal(t, packet, header)
			}
			for target := byte(0); target <= 3; target++ {
				for _, group := range []uint64{7, 8} {
					rx := &GRPCTransport{protocol: mk(target, group)}
					err = rx.decodeRaftMessage(packet, new(raftpb.Message))
					if sender == target && (group == 7 || target == 0) {
						require.NoError(t, err)
					} else {
						require.Error(t, err)
					}
				}
			}
		}
	}
}

type activatedPipelineReceiptFSM struct {
	testStateMachine
	rejection error
}

func (f *activatedPipelineReceiptFSM) ValidateDynamoReceiptRecovery(group uint64, required bool) error {
	if group != 7 || !required {
		return f.rejection
	}
	return nil
}

func TestDynamoReceiptPipelineStartupRequiresMatchingWire(t *testing.T) {
	for _, group := range []uint64{0, 7} {
		e := newPipelineAdmissionFixture(t)
		rejection := errors.New("active item receipts require matching transport")
		e.fsm = &activatedPipelineReceiptFSM{rejection: rejection}
		e.groupID = 7
		e.protocol = groupProtocol{group: group, required: raftbootstrap.RequiredFeatures{DynamoReceipts: group != 0}}
		require.NoError(t, e.queuePipelineStartup(false))
		require.Len(t, e.storagePipeline.applyDeferred, 1)
		task := e.storagePipeline.applyDeferred[0]
		t.Cleanup(task.permit.Release)
		_, err := task.work.run()
		if group == 0 {
			require.ErrorIs(t, err, rejection)
		} else {
			require.NoError(t, err)
		}
	}
}
