package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func proposalTurnPut() *pb.Request {
	key := []byte("key")
	return onePhaseTxnRequestWithPrevCommit(15, 20, 0, key,
		[]*Elem[OP]{{Op: Put, Key: key, Value: []byte("value")}}, nil, 0, nil)
}

func TestIsProposalTurnPayloadOrdinary1PC(t *testing.T) {
	leader := &ordinaryBenchmarkLeader{}
	proxy := NewLeaderProxyWithEngine(leader)
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	coord := NewCoordinatorWithEngine(proxy, leader)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	_, err := coord.Dispatch(t.Context(), &OperationGroup[OP]{
		IsTxn: true, StartTS: 15, CommitTS: 20,
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("key"), Value: []byte("value")}},
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, leader.proposals)
	frame := leader.frame
	require.NotEmpty(t, frame)
	require.Equal(t, raftEncodeSingle, frame[0])
	var f *kvFSM
	before := bytes.Clone(frame)
	require.True(t, f.IsProposalTurnPayload(frame))
	require.Equal(t, before, frame)
	require.False(t, f.IsAppendBatchPayload(frame))
}

func TestIsProposalTurnPayloadReadDependentSharded1PC(t *testing.T) {
	leader := &ordinaryBenchmarkLeader{}
	proxy := NewLeaderProxyWithEngine(leader)
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	st := store.NewMVCCStore()
	group := &ShardGroup{Engine: leader, Txn: proxy, Store: st}
	groups := map[uint64]*ShardGroup{1: group}
	shards := NewShardStore(routes, groups)
	coord := NewShardedCoordinator(routes, groups, 1, NewHLC(), shards)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	key := []byte("key")
	_, err := coord.Dispatch(t.Context(), &OperationGroup[OP]{
		IsTxn: true, StartTS: 15, CommitTS: 20,
		ReadKeys: [][]byte{key}, ObservedRouteVersion: EncodeObservedRouteVersion(1),
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("value")}},
	})
	require.NoError(t, err)
	requests, err := decodeRaftRequests(leader.frame)
	require.NoError(t, err)
	require.Len(t, requests, 1)
	require.Equal(t, [][]byte{key}, requests[0].ReadKeys)
	require.Equal(t, EncodeObservedRouteVersion(1), requests[0].ObservedRouteVersion)
	require.True(t, (*kvFSM)(nil).IsProposalTurnPayload(leader.frame))
	require.False(t, (*kvFSM)(nil).IsAppendBatchPayload(leader.frame))
}

// Marshal directly so malformed requests can reach the classifier in tests.
func proposalTurnTestFrame(t *testing.T, prefix []byte, req *pb.Request) []byte {
	t.Helper()
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	return append(bytes.Clone(prefix), body...)
}

func TestIsProposalTurnPayloadFrames(t *testing.T) {
	put := proposalTurnPut()
	cas := casApplyRequest(15, 20, 10, "key", "value")
	batch, err := marshalRaftCommand([]*pb.Request{put, put})
	require.NoError(t, err)
	casFrame, err := marshalRaftCommand([]*pb.Request{cas})
	require.NoError(t, err)
	single := proposalTurnTestFrame(t, []byte{raftEncodeSingle}, put)
	for _, tc := range []struct {
		name  string
		frame []byte
		want  bool
	}{
		{"standalone CAS", casFrame, true},
		{"empty", nil, false},
		{"missing put body", single[:1], false},
		{"truncated put", single[:len(single)-1], false},
		{"truncated CAS prefix", casFrame[:len(versionCASFrame)-1], false},
		{"truncated CAS body", casFrame[:len(casFrame)-1], false},
		{"bare protobuf", single[1:], false},
		{"CAS inside single", proposalTurnTestFrame(t, single[:1], cas), false},
		{"ordinary in CAS frame", proposalTurnTestFrame(t, []byte(versionCASFrame), put), false},
		{"batch", batch, false},
		{"unknown opcode", prependByte(0xff, single), false},
		{"future CAS version", append([]byte("\x06CAS\xff"), casFrame[len(versionCASFrame):]...), false},
		{"migration activation", EncodeMigrationVersionIdentityActivation(), false},
		{"migration cleanup", prependByte(raftEncodeMigrationCleanup, single), false},
		{"fence activation", EncodeCommitTSFenceActivation(), false},
		{"encryption", prependByte(fsmwire.OpRegistration, single), false},
		{"lease", marshalHLCLeaseRenew(20), false},
		{"duplicate txn flag", append(bytes.Clone(single), 0x08, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := bytes.Clone(tc.frame)
			require.Equal(t, tc.want, (*kvFSM)(nil).IsProposalTurnPayload(tc.frame))
			require.Equal(t, before, tc.frame)
		})
	}
}

func TestIsProposalTurnPayloadRequestFields(t *testing.T) {
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 100, protowire.VarintType), 1)
	for _, tc := range []struct {
		name string
		edit func(*pb.Request)
	}{
		{"raw", func(r *pb.Request) { r.IsTxn = false }},
		{"prepare", func(r *pb.Request) { r.Phase = pb.Phase_PREPARE }},
		{"commit", func(r *pb.Request) { r.Phase = pb.Phase_COMMIT }},
		{"rollback", func(r *pb.Request) { r.Phase = pb.Phase_ABORT }},
		{"zero start", func(r *pb.Request) { r.Ts = 0 }},
		{"start at commit", func(r *pb.Request) { r.Ts = 20 }},
		{"missing data", func(r *pb.Request) { r.Mutations = r.Mutations[:1] }},
		{"extra data", func(r *pb.Request) { r.Mutations = append(r.Mutations, r.Mutations[1]) }},
		{"reordered", func(r *pb.Request) { r.Mutations[0], r.Mutations[1] = r.Mutations[1], r.Mutations[0] }},
		{"read set", func(r *pb.Request) { r.ReadKeys = [][]byte{[]byte("r")} }},
		{"fence bypass", func(r *pb.Request) { r.WriteFenceBypassKeys = [][]byte{r.Mutations[1].Key} }},
		{"floor", func(r *pb.Request) { r.TimestampAdmissionFloor = 1 }},
		{"operation ID", func(r *pb.Request) { r.TimestampBindingOperationId = []byte("op") }},
		{"orphan admission term", func(r *pb.Request) { r.TimestampBindingAdmissionTerm = 1 }},
		{"unknown request", func(r *pb.Request) { r.ProtoReflect().SetUnknown(unknown) }},
		{"unknown header", func(r *pb.Request) { r.Mutations[0].ProtoReflect().SetUnknown(unknown) }},
		{"unknown mutation", func(r *pb.Request) { r.Mutations[1].ProtoReflect().SetUnknown(unknown) }},
		{"changed header key", func(r *pb.Request) { r.Mutations[0].Key = []byte(txnMetaPrefix + "x") }},
		{"header absent", func(r *pb.Request) { r.Mutations[0].RequireAbsent = true }},
		{"stamp offset", func(r *pb.Request) { r.Mutations[1].CommitTsValueOffset = 1 }},
		{"absent", func(r *pb.Request) { r.Mutations[1].RequireAbsent = true }},
		{"prefix delete", func(r *pb.Request) { r.Mutations[1].Op = pb.Op_DEL_PREFIX }},
		{"delete", func(r *pb.Request) { r.Mutations[1].Op = pb.Op_DEL }},
		{"unknown op", func(r *pb.Request) { r.Mutations[1].Op = pb.Op(99) }},
		{"trailing metadata", func(r *pb.Request) { r.Mutations[0].Value = append(r.Mutations[0].Value, 0xff) }},
		{"empty metadata", func(r *pb.Request) { r.Mutations[0].Value = nil }},
		{"wrong primary", func(r *pb.Request) { r.Mutations[1].Key = []byte("bad") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			put, cas := proposalTurnPut(), casApplyRequest(15, 20, 10, "key", "value")
			tc.edit(put)
			tc.edit(cas)
			require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(proposalTurnTestFrame(t, []byte{raftEncodeSingle}, put)))
			require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(proposalTurnTestFrame(t, []byte(versionCASFrame), cas)))
		})
	}
}

func TestIsProposalTurnPayloadPutShape(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*pb.Request)
	}{
		{"multiple read keys", func(r *pb.Request) { r.ReadKeys = [][]byte{[]byte("key"), []byte("other")} }},
		{"internal read alias", func(r *pb.Request) { r.ReadKeys = [][]byte{[]byte("!mig|alias|key")} }},
		{"CAS group", func(r *pb.Request) { r.VersionCasGroupId = 1 }},
		{"expected version on PUT", func(r *pb.Request) { r.Mutations[1].ExpectedCommitTs = 1 }},
		{"predicate on header", func(r *pb.Request) { r.Mutations[0].ExpectedCommitTs = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := proposalTurnPut()
			tc.edit(req)
			require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)))
		})
	}
}

func TestIsProposalTurnPayloadCASProof(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*pb.Request)
	}{
		{"missing route proof", func(r *pb.Request) { r.ObservedRouteVersion = 0 }},
		{"missing group", func(r *pb.Request) { r.VersionCasGroupId = 0 }},
		{"missing expected version", func(r *pb.Request) { r.Mutations[1].ExpectedCommitTs = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := casApplyRequest(15, 20, 10, "key", "value")
			tc.edit(req)
			frame := proposalTurnTestFrame(t, []byte(versionCASFrame), req)
			require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(frame))
		})
	}
}

func TestIsProposalTurnPayloadCASMetadataV2(t *testing.T) {
	req := casApplyRequest(15, 20, 10, "key", "value")
	meta := encodeTxnMetaV2(TxnMeta{PrimaryKey: req.Mutations[1].Key, CommitTS: 20})
	req.Mutations[0].Value = meta
	frame := proposalTurnTestFrame(t, []byte(versionCASFrame), req)
	require.True(t, (*kvFSM)(nil).IsProposalTurnPayload(frame))

	// An explicitly encoded zero retry timestamp decodes to the same value.
	meta[1] |= txnMetaFlagPrevCommitTS
	meta = append(meta, make([]byte, uint64FieldSize)...)
	req.Mutations[0].Value = meta
	frame = proposalTurnTestFrame(t, []byte(versionCASFrame), req)
	_, err := DecodeVersionCASRaftPayload(frame)
	require.NoError(t, err)
	require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(frame))
}

func TestIsProposalTurnPayloadMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*TxnMeta)
	}{
		{"no commit", func(m *TxnMeta) { m.CommitTS = 0 }},
		{"lock TTL", func(m *TxnMeta) { m.LockTTLms = 1 }},
		{"retry", func(m *TxnMeta) { m.PrevCommitTS = 12 }},
		{"prepare evidence", func(m *TxnMeta) { m.PrepareCommitTS = 20 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := proposalTurnPut()
			meta := TxnMeta{PrimaryKey: req.Mutations[1].Key, CommitTS: 20}
			tc.edit(&meta)
			req.Mutations[0].Value = EncodeTxnMeta(meta)
			require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)))
		})
	}
}

func TestIsProposalTurnPayloadInternalKeys(t *testing.T) {
	for _, key := range [][]byte{
		nil, txnLockKey([]byte("k")), []byte(txnMetaPrefix), distribution.CatalogVersionKey(),
		distribution.MigrationStagedDataKey(7, []byte("k")), []byte("!dist|route|1"),
		[]byte(sqsRoutePrefix + "global"), []byte(store.ReplicatedControlPrefix + "state"),
		[]byte(store.RaftControlMetadataPrefix + "P"),
	} {
		req := onePhaseReq(15, 20, 0, key, []byte("value"))
		require.Falsef(t, (*kvFSM)(nil).IsProposalTurnPayload(proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)), "%q", key)
	}
}

func TestIsProposalTurnPayloadSize(t *testing.T) {
	for _, req := range []*pb.Request{proposalTurnPut(), casApplyRequest(15, 20, 10, "key", "value")} {
		req.Mutations[1].Value = make([]byte, maxProposalTurnPayloadSize)
		frame, err := marshalRaftCommand([]*pb.Request{req})
		require.NoError(t, err)
		excess := len(frame) - maxProposalTurnPayloadSize
		// These lengths use the same protobuf varint width.
		req.Mutations[1].Value = req.Mutations[1].Value[:maxProposalTurnPayloadSize-excess+1]
		frame, err = marshalRaftCommand([]*pb.Request{req})
		require.NoError(t, err)
		require.Len(t, frame, maxProposalTurnPayloadSize+1)
		require.False(t, (*kvFSM)(nil).IsProposalTurnPayload(frame))
		req.Mutations[1].Value = req.Mutations[1].Value[:len(req.Mutations[1].Value)-1]
		frame, err = marshalRaftCommand([]*pb.Request{req})
		require.NoError(t, err)
		require.Len(t, frame, maxProposalTurnPayloadSize)
		require.True(t, (*kvFSM)(nil).IsProposalTurnPayload(frame))
	}
}
