package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestIsAppendBatchPayload(t *testing.T) {
	req := casApplyRequest(15, 20, 10, "key", "\x00after\xff")
	frame, err := marshalRaftCommand([]*pb.Request{req})
	require.NoError(t, err)
	before := bytes.Clone(frame)
	var f *kvFSM // Classification needs no FSM state.
	require.True(t, f.IsAppendBatchPayload(frame))
	require.Equal(t, before, frame)

	put := onePhaseReq(15, 20, 0, []byte("key"), []byte("after"))
	single, err := marshalRaftCommand([]*pb.Request{put})
	require.NoError(t, err)
	batch, err := marshalRaftCommand([]*pb.Request{put, put})
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"ordinary put", single},
		{"ordinary batch", batch},
		{"unframed CAS", frame[len(versionCASFrame):]},
		{"unsupported CAS version", append([]byte("\x06CAS\xff"), frame[len(versionCASFrame):]...)},
		{"truncated prefix", frame[:len(versionCASFrame)-1]},
		{"missing body", frame[:len(versionCASFrame)]},
		{"truncated body", frame[:len(frame)-1]},
		{"migration activation", EncodeMigrationVersionIdentityActivation()},
		{"commit timestamp fence activation", EncodeCommitTSFenceActivation()},
		{"timestamp lease", marshalHLCLeaseRenew(20)},
		{"encryption control", prependByte(fsmwire.OpRegistration, frame)},
		{"migration cleanup", prependByte(raftEncodeMigrationCleanup, frame)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, f.IsAppendBatchPayload(tc.payload))
		})
	}
}

func TestIsAppendBatchPayloadRejectsInvalidCAS(t *testing.T) {
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 100, protowire.VarintType), 1)
	for _, tc := range []struct {
		name string
		edit func(*pb.Request)
	}{
		{"missing expected version", func(r *pb.Request) { r.Mutations[1].ExpectedCommitTs = 0 }},
		{"missing route version", func(r *pb.Request) { r.ObservedRouteVersion = 0 }},
		{"write fence bypass", func(r *pb.Request) { r.WriteFenceBypassKeys = [][]byte{r.Mutations[1].Key} }},
		{"extra mutation", func(r *pb.Request) { r.Mutations = append(r.Mutations, r.Mutations[1]) }},
		{"orphan binding term", func(r *pb.Request) { r.TimestampBindingAdmissionTerm = 1 }},
		{"unknown request field", func(r *pb.Request) { r.ProtoReflect().SetUnknown(unknown) }},
		{"unknown header field", func(r *pb.Request) { r.Mutations[0].ProtoReflect().SetUnknown(unknown) }},
		{"unknown CAS mutation field", func(r *pb.Request) { r.Mutations[1].ProtoReflect().SetUnknown(unknown) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := casApplyRequest(15, 20, 10, "key", "after")
			tc.edit(req)
			// Bypass proposal validation to exercise the receiving FSM boundary.
			body, err := proto.Marshal(req)
			require.NoError(t, err)
			require.False(t, (*kvFSM)(nil).IsAppendBatchPayload(append([]byte(versionCASFrame), body...)))
		})
	}
}

func TestIsAppendBatchPayloadTxnMeta(t *testing.T) {
	meta := TxnMeta{PrimaryKey: []byte("key"), CommitTS: 20}
	emptyPrimary := TxnMeta{CommitTS: 20}
	legacyEmpty := append(encodeTxnMetaV1(emptyPrimary), 0xff)
	decoded, err := DecodeTxnMeta(legacyEmpty)
	require.NoError(t, err)
	require.Equal(t, emptyPrimary, decoded)

	for _, tc := range []struct {
		name      string
		wire      []byte
		wantFrame bool
		wantBatch bool
	}{
		{"V1", encodeTxnMetaV1(meta), true, true},
		{"V2", encodeTxnMetaV2(meta), true, true},
		{"V1 trailing", append(encodeTxnMetaV1(meta), 0xff), true, false},
		{"V1 zero primary trailing", legacyEmpty, false, false},
		{"V2 trailing", append(encodeTxnMetaV2(meta), 0xff), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := casApplyRequest(15, 20, 10, "key", "after")
			req.Mutations[0].Value = tc.wire
			body, err := proto.Marshal(req)
			require.NoError(t, err)
			frame := append([]byte(versionCASFrame), body...)
			_, err = DecodeVersionCASRaftPayload(frame)
			if tc.wantFrame {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrInvalidRequest)
			}
			require.Equal(t, tc.wantBatch, (*kvFSM)(nil).IsAppendBatchPayload(frame))
		})
	}
}
