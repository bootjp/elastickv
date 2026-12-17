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
		{"retry receipt", func(r *pb.Request) {
			r.Mutations[0].Value = EncodeTxnMeta(TxnMeta{
				PrimaryKey: r.Mutations[1].Key, CommitTS: 20, AttemptID: bytes.Repeat([]byte{1}, txnAttemptIDSize),
			})
		}},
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

func freshAppendPut() *pb.Request {
	req := proposalTurnPut()
	req.ReadKeys = [][]byte{req.Mutations[1].Key}
	req.ObservedRouteVersion = EncodeObservedRouteVersion(1)
	return req
}

// The follower's existing CAS predicate has different limits and V2 metadata
// rules from the leader proposal turn. Preserve both independently.
func TestIsAppendBatchPayloadPreservesCASRules(t *testing.T) {
	req := casApplyRequest(15, 20, 10, "key", "value")
	meta := encodeTxnMetaV2(TxnMeta{PrimaryKey: req.Mutations[1].Key, CommitTS: 20})
	meta[1] |= txnMetaFlagPrevCommitTS
	meta = append(meta, make([]byte, uint64FieldSize)...)
	req.Mutations[0].Value = meta
	frame := proposalTurnTestFrame(t, []byte(versionCASFrame), req)
	var f *kvFSM
	require.False(t, f.IsProposalTurnPayload(frame))
	require.True(t, f.IsAppendBatchPayload(frame))
	req = casApplyRequest(15, 20, 10, "key", "value")
	req.Mutations[1].Value = make([]byte, maxProposalTurnPayloadSize)
	frame = proposalTurnTestFrame(t, []byte(versionCASFrame), req)
	require.False(t, f.IsProposalTurnPayload(frame))
	require.True(t, f.IsAppendBatchPayload(frame))
}

func TestIsAppendBatchPayloadFreshShape(t *testing.T) {
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 100, protowire.VarintType), 1)
	for _, tc := range []struct {
		name string
		edit func(*pb.Request)
	}{
		{"no read dependency", func(r *pb.Request) { r.ReadKeys = nil }},
		{"no route proof", func(r *pb.Request) { r.ObservedRouteVersion = 0 }},
		{"different read key", func(r *pb.Request) { r.ReadKeys = [][]byte{[]byte("other")} }},
		{"repeated read key", func(r *pb.Request) { r.ReadKeys = append(r.ReadKeys, r.ReadKeys[0]) }},
		{"extra write", func(r *pb.Request) { r.Mutations = append(r.Mutations, &pb.Mutation{Key: []byte("other")}) }},
		{"internal namespace", func(r *pb.Request) {
			key := []byte("!mig|alias|key")
			r.Mutations[1].Key, r.ReadKeys[0] = key, key
			r.Mutations[0].Value = EncodeTxnMeta(TxnMeta{PrimaryKey: key, CommitTS: 20})
		}},
		{"retry", func(r *pb.Request) {
			r.Mutations[0].Value = EncodeTxnMeta(TxnMeta{PrimaryKey: r.ReadKeys[0], CommitTS: 20, PrevCommitTS: 12})
		}},
		{"binding", func(r *pb.Request) { r.TimestampBindingOperationId = []byte("op") }},
		{"request unknown", func(r *pb.Request) { r.ProtoReflect().SetUnknown(unknown) }},
		{"mutation unknown", func(r *pb.Request) { r.Mutations[1].ProtoReflect().SetUnknown(unknown) }},
		{"header unknown", func(r *pb.Request) { r.Mutations[0].ProtoReflect().SetUnknown(unknown) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := freshAppendPut()
			tc.edit(req)
			frame := proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)
			require.False(t, (*kvFSM)(nil).IsAppendBatchPayload(frame))
		})
	}
}

func TestIsAppendBatchPayloadFreshSizeAndFraming(t *testing.T) {
	req := freshAppendPut()
	batch, err := marshalRaftCommand([]*pb.Request{req, req})
	require.NoError(t, err)
	var f *kvFSM
	require.False(t, f.IsAppendBatchPayload(batch))
	req.Mutations[1].Value = make([]byte, maxProposalTurnPayloadSize)
	frame := proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)
	excess := len(frame) - maxProposalTurnPayloadSize
	req.Mutations[1].Value = req.Mutations[1].Value[:maxProposalTurnPayloadSize-excess+1]
	frame = proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)
	require.Len(t, frame, maxProposalTurnPayloadSize+1)
	require.False(t, f.IsAppendBatchPayload(frame))
	req.Mutations[1].Value = req.Mutations[1].Value[:len(req.Mutations[1].Value)-1]
	frame = proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)
	require.Len(t, frame, maxProposalTurnPayloadSize)
	before := bytes.Clone(frame)
	require.True(t, f.IsAppendBatchPayload(frame))
	require.Equal(t, before, frame)
}
