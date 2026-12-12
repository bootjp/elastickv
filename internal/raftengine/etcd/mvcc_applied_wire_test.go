package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestMVCCAppliedReportPreservesLegacySignedFrame(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	message := raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Context: []byte("read-index-context")}
	wire, err := f.auth[2].signFrame(message, mvccPeerWireContext{AppliedIndex: 17})
	require.NoError(t, err)
	verifyLegacyMVCCFrame(t, f.auth[1], wire)
	frame, err := f.auth[1].verify(wire)
	require.NoError(t, err)
	require.Equal(t, uint64(17), frame.AppliedIndex)
	_, remaining, found, err := extractMVCCPromotionWire(&wire)
	require.NoError(t, err)
	require.False(t, found)
	require.NotEmpty(t, remaining)
	wire.ProtoReflect().SetUnknown(nil)
	_, err = f.auth[1].verify(wire)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}

func TestMVCCAppliedReportRejectsDuplicateAndMalformedFields(t *testing.T) {
	t.Parallel()
	valid := protowire.AppendTag(nil, mvccAppliedWireTag, protowire.VarintType)
	valid = protowire.AppendVarint(valid, 4)
	for _, invalid := range [][]byte{
		append(append([]byte(nil), valid...), valid...),
		protowire.AppendVarint(protowire.AppendTag(nil, mvccAppliedWireTag, protowire.VarintType), 0),
		protowire.AppendBytes(protowire.AppendTag(nil, mvccAppliedWireTag, protowire.BytesType), []byte{4}),
	} {
		_, _, err := extractMVCCAppliedWire(invalid)
		require.ErrorIs(t, err, errMVCCPeerParticipation)
	}
}
