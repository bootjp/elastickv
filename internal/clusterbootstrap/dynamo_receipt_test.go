package clusterbootstrap

import (
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestDynamoReceiptBootstrapAdmission(t *testing.T) {
	t.Parallel()
	marker := binary.BigEndian.AppendUint64([]byte(raftengine.DynamoReceiptActivationFrame), 7)
	marker = append(marker, make([]byte, 32)...)
	require.NoError(t, ValidateBootstrapAdmissionPayload(raftadmission.Maintenance, marker))
	require.ErrorIs(t, ValidateBootstrapAdmissionPayload(raftadmission.Data, marker), ErrBootstrapAdmissionPayload)
	require.ErrorIs(t, ValidateBootstrapAdmissionPayload(raftadmission.Maintenance, marker[:len(marker)-1]), ErrBootstrapAdmissionPayload)
	key := []byte(kv.DynamoItemPrefix + "table|1|a\x00\x01")
	meta := kv.TxnMeta{PrimaryKey: key, CommitTS: 20, AttemptID: []byte("original-attempt"), DynamoItemReceipt: true}
	request := &pb.Request{Ts: 10, IsTxn: true, Mutations: []*pb.Mutation{
		{Key: []byte(kv.TxnKeyPrefix + "meta|"), Op: pb.Op_PUT, Value: kv.EncodeTxnMeta(meta)},
		{Key: key, Op: pb.Op_PUT, Value: []byte("new item")},
	}}
	body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	require.NoError(t, err)
	frame := append([]byte(raftengine.DynamoItemFrame), body...)
	require.NoError(t, ValidateBootstrapAdmissionPayload(raftadmission.Data, frame))
	batch, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{request}})
	require.NoError(t, err)
	for _, invalid := range [][]byte{body, append([]byte{BootstrapPayloadSingle}, body...), append([]byte{BootstrapPayloadBatch}, batch...), frame[:len(frame)-1], append([]byte(raftengine.DynamoItemFrame), frame...)} {
		require.ErrorIs(t, ValidateBootstrapAdmissionPayload(raftadmission.Data, invalid), ErrBootstrapAdmissionPayload)
	}
	require.ErrorIs(t, ValidateBootstrapAdmissionPayload(raftadmission.Maintenance, frame), ErrBootstrapAdmissionPayload)
}
