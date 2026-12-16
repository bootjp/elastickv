package etcd

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// This reproduces the pre-extension verifier's v1 statement. It knows only
// the original frame fields and still authenticates the unknown protobuf tag.
func verifyLegacyMVCCFrame(t *testing.T, auth *MVCCPeerAuthentication, msg raftpb.Message) {
	t.Helper()
	require.True(t, bytes.HasPrefix(msg.Context, []byte(mvccPeerContextMagic)))
	var old struct {
		Participation mvccPeerParticipation
		Payload       [32]byte
		RaftContext   []byte
		Signature     []byte
	}
	require.NoError(t, json.Unmarshal(msg.Context[len(mvccPeerContextMagic):], &old))
	statement, err := auth.statement(msg, mvccPeerWireContext{
		Participation: old.Participation, Payload: old.Payload, RaftContext: old.RaftContext,
	})
	require.NoError(t, err)
	require.True(t, ed25519.Verify(auth.peers[msg.GetFrom()], statement, old.Signature))
	require.Equal(t, []byte("read-index-context"), old.RaftContext)
}

func TestMVCCPromotionWirePreservesLegacyFrameAndRaftContext(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Context: []byte("read-index-context")}
	wire, err := f.auth[1].signFrame(message, mvccPeerWireContext{Grants: [][]byte{proof}})
	require.NoError(t, err)
	body, err := proto.Marshal(&wire)
	require.NoError(t, err)
	var afterTransport raftpb.Message
	require.NoError(t, proto.Unmarshal(body, &afterTransport))
	verifyLegacyMVCCFrame(t, f.auth[3], afterTransport)
	frame, err := f.auth[3].verify(afterTransport)
	require.NoError(t, err)
	require.Equal(t, [][]byte{proof}, frame.Grants)
	require.Equal(t, message.Context, frame.RaftContext)
	_, unknown, found, err := extractMVCCPromotionWire(&afterTransport)
	require.NoError(t, err)
	require.True(t, found)
	require.Empty(t, unknown)

	stripped := afterTransport
	stripped.ProtoReflect().SetUnknown(nil)
	_, err = f.auth[3].verify(stripped)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}

func TestMVCCPromotionWireRejectsInvalidLengthsAndDuplicateTag(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	valid, err := encodeMVCCPromotionWire(mvccPeerWireContext{Promotion: proof})
	require.NoError(t, err)
	for _, invalid := range [][]byte{
		nil, {2, 0, 0, 0, 0}, valid[:len(valid)-1], append(append([]byte(nil), valid...), 0),
	} {
		_, _, err := decodeMVCCPromotionWire(invalid, 3)
		require.ErrorIs(t, err, errMVCCPeerParticipation)
	}
	message := raftpb.Message{}
	unknown := protowire.AppendTag(nil, mvccPromotionWireTag, protowire.BytesType)
	unknown = protowire.AppendBytes(unknown, valid)
	message.ProtoReflect().SetUnknown(append(append([]byte(nil), unknown...), unknown...))
	_, _, _, err = extractMVCCPromotionWire(&message)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}
