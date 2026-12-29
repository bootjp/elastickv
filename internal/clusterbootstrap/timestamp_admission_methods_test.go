package clusterbootstrap

import (
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestTimestampAdmissionMethodsArePrivateAndGroupScoped(t *testing.T) {
	public := BootstrapPublicGRPCMethods()
	for _, name := range []string{pb.Internal_IssueBoundTimestamp_FullMethodName, pb.Internal_LookupTimestampBinding_FullMethodName,
		pb.Internal_ProposeTwoGroupPrepare_FullMethodName, pb.Internal_VerifyTwoGroupPrepare_FullMethodName,
		pb.Internal_ProposeTwoGroupTerminal_FullMethodName, pb.Internal_ProbeTwoGroupPrepareEvidence_FullMethodName} {
		require.False(t, slices.Contains(public, name), "timestamp admission cannot bypass peer sessions")
	}
	for _, tc := range []struct {
		group uint64
		name  string
		req   any
		reply any
	}{
		{0, pb.Internal_IssueBoundTimestamp_FullMethodName,
			&pb.IssueBoundTimestampRequest{MinTimestamp: 10, PhysicalBandProtocolVersion: 1},
			&pb.IssueBoundTimestampResponse{Timestamp: 11, PhysicalBandProtocolVersion: 1, CommittedBandEnd: 0xffff}},
		{17, pb.Internal_LookupTimestampBinding_FullMethodName, &pb.LookupTimestampBindingRequest{OperationId: append([]byte{1}, make([]byte, 15)...)}, &pb.LookupTimestampBindingResponse{AppliedIndex: 1}},
	} {
		methods := TimestampAdmissionPeerMethods(tc.group)
		if tc.group == 0 {
			require.Len(t, methods, 1)
		} else {
			require.Len(t, methods, 5)
			require.Equal(t, pb.Internal_ProposeTwoGroupPrepare_FullMethodName, methods[1].Name)
			require.False(t, methods[1].AllowPublic)
			_, err := methods[1].BoundRequest(peersession.RequestBinding{Group: tc.group}, &pb.ProposeTwoGroupPrepareRequest{})
			require.Error(t, err)
			for _, method := range methods[2:] {
				require.False(t, method.AllowPublic)
			}
			_, err = methods[2].BoundRequest(peersession.RequestBinding{Group: tc.group}, &pb.VerifyTwoGroupPrepareRequest{})
			require.Error(t, err)
			_, err = methods[3].BoundRequest(peersession.RequestBinding{Group: tc.group}, &pb.ProposeTwoGroupTerminalRequest{})
			require.Error(t, err)
			probe := methods[4]
			binding := peersession.RequestBinding{Group: tc.group, From: peersession.Node{Member: 2}, To: peersession.Node{Member: 1}}
			message, err := probe.BoundRequest(binding, &pb.ProbeTwoGroupPrepareEvidenceRequest{Version: 1})
			require.NoError(t, err)
			_, err = probe.Reply(message, &pb.ProbeTwoGroupPrepareEvidenceResponse{Version: 1, GroupId: tc.group, AppliedIndex: 3, LeaderTerm: 2})
			require.NoError(t, err)
			_, err = probe.BoundRequest(binding, &pb.ProbeTwoGroupPrepareEvidenceRequest{})
			require.Error(t, err)
			_, err = probe.BoundRequest(peersession.RequestBinding{Group: tc.group + 1}, &pb.ProbeTwoGroupPrepareEvidenceRequest{Version: 1})
			require.Error(t, err)
			_, err = probe.Reply(message, &pb.ProbeTwoGroupPrepareEvidenceResponse{Version: 1, GroupId: tc.group + 1, AppliedIndex: 3, LeaderTerm: 2})
			require.Error(t, err)
		}
		method := methods[0]
		require.Equal(t, tc.name, method.Name)
		require.False(t, method.AllowPublic)
		binding := peersession.RequestBinding{Group: tc.group, From: peersession.Node{Member: 2}, To: peersession.Node{Member: 1}}
		message, err := method.BoundRequest(binding, tc.req)
		require.NoError(t, err)
		require.Equal(t, peersession.Control, message.Traffic)
		require.Equal(t, tc.group, message.Group)
		_, err = method.Reply(message, tc.reply)
		require.NoError(t, err)
		if tc.group == 0 {
			_, err = method.BoundRequest(binding, &pb.IssueBoundTimestampRequest{MinTimestamp: 10})
			require.Error(t, err, "old request cannot select physical-band issuance")
			_, err = method.Reply(message, &pb.IssueBoundTimestampResponse{Timestamp: 11})
			require.Error(t, err, "old response cannot satisfy the versioned contract")
		}
		binding.Group++
		_, err = method.BoundRequest(binding, tc.req)
		require.Error(t, err)
	}
}

func peerPrepareManifest() *pb.TwoGroupPrepareManifest {
	prepare := func(key string) *pb.Request {
		return &pb.Request{IsTxn: true, Phase: pb.Phase_PREPARE, Ts: 10, Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("home-key"), CommitTS: 42, PrepareCommitTS: 42, LockTTLms: 1000})},
			{Op: pb.Op_PUT, Key: []byte(key), Value: []byte("value")},
		}}
	}
	return &pb.TwoGroupPrepareManifest{
		Version: 1, PrimaryGroupId: 1, PersistenceTimestamp: 42,
		// The v1 operation ID for primary key "home-key" at start timestamp 10.
		OperationId: []byte{0x08, 0xc0, 0xcb, 0xe1, 0xb7, 0x61, 0x8d, 0x49, 0x2d, 0x8f, 0x93, 0xff, 0x9c, 0x0b, 0x59, 0x12},
		Participants: []*pb.TwoGroupPrepareParticipant{
			{GroupId: 1, Prepare: prepare("home-key")},
			{GroupId: 2, Prepare: prepare("secondary-key")},
		},
	}
}

func TestTimestampAdmissionPeerPayloads(t *testing.T) {
	t.Parallel()
	manifest := peerPrepareManifest()
	require.True(t, kv.ValidTwoGroupPrepareManifest(manifest))
	for _, tc := range []struct {
		group      uint64
		name       string
		req, reply proto.Message
	}{
		{0, pb.Internal_IssueBoundTimestamp_FullMethodName, &pb.IssueBoundTimestampRequest{PhysicalBandProtocolVersion: 1}, &pb.IssueBoundTimestampResponse{Timestamp: 11, PhysicalBandProtocolVersion: 1, CommittedBandEnd: 0xffff}},
		{1, pb.Internal_LookupTimestampBinding_FullMethodName, &pb.LookupTimestampBindingRequest{OperationId: manifest.OperationId}, &pb.LookupTimestampBindingResponse{AppliedIndex: 1}},
		{1, pb.Internal_ProposeTwoGroupPrepare_FullMethodName, &pb.ProposeTwoGroupPrepareRequest{Manifest: manifest}, &pb.ProposeTwoGroupPrepareResponse{CommitIndex: 1, LeaderTerm: 2}},
		{2, pb.Internal_VerifyTwoGroupPrepare_FullMethodName, &pb.VerifyTwoGroupPrepareRequest{Manifest: manifest}, &pb.VerifyTwoGroupPrepareResponse{AppliedIndex: 2, LeaderTerm: 3}},
		{1, pb.Internal_ProposeTwoGroupTerminal_FullMethodName, &pb.ProposeTwoGroupTerminalRequest{Manifest: manifest, Decision: pb.Phase_COMMIT}, &pb.ProposeTwoGroupTerminalResponse{CommitIndex: 3, LeaderTerm: 2}},
		{2, pb.Internal_ProbeTwoGroupPrepareEvidence_FullMethodName, &pb.ProbeTwoGroupPrepareEvidenceRequest{Version: 1}, &pb.ProbeTwoGroupPrepareEvidenceResponse{Version: 1, GroupId: 2, AppliedIndex: 3, LeaderTerm: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			methods := TimestampAdmissionPeerMethods(tc.group)
			index := slices.IndexFunc(methods, func(m peersession.Method) bool { return m.Name == tc.name })
			require.GreaterOrEqual(t, index, 0)
			method := methods[index]
			binding := peersession.RequestBinding{Group: tc.group, From: peersession.Node{Member: 5}, To: peersession.Node{Member: 2}}
			message, err := method.BoundRequest(binding, tc.req)
			require.NoError(t, err)
			require.Equal(t, bootstrapControlMessage(binding), message)
			reply, err := method.Reply(message, tc.reply)
			require.NoError(t, err)
			require.Equal(t, bootstrapControlReply(message), reply)
			for _, bad := range invalidPeerPayloads(tc.req, tc.reply) {
				_, err = method.BoundRequest(binding, bad)
				require.ErrorIs(t, err, peersession.ErrFormat)
			}
			for _, bad := range invalidPeerPayloads(tc.reply, tc.req) {
				_, err = method.Reply(message, bad)
				require.ErrorIs(t, err, peersession.ErrFormat)
			}
			binding.Group++
			_, err = method.BoundRequest(binding, tc.req)
			require.ErrorIs(t, err, peersession.ErrFormat)
		})
	}
}

func invalidPeerPayloads(valid, other proto.Message) []proto.Message {
	unknown := proto.Clone(valid)
	unknown.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 0x01})
	return []proto.Message{nil, other, valid.ProtoReflect().Type().Zero().Interface(), unknown}
}

func TestTwoGroupPeerManifestAndDecision(t *testing.T) {
	t.Parallel()
	m := peerPrepareManifest()
	_, err := verifyTwoGroupPrepareMethod(3).BoundRequest(peersession.RequestBinding{Group: 3}, &pb.VerifyTwoGroupPrepareRequest{Manifest: m})
	require.ErrorIs(t, err, peersession.ErrFormat)
	terminal := proposeTwoGroupTerminalMethod(1)
	req := &pb.ProposeTwoGroupTerminalRequest{Manifest: m, Decision: pb.Phase_PREPARE}
	_, err = terminal.BoundRequest(peersession.RequestBinding{Group: 1}, req)
	require.ErrorIs(t, err, peersession.ErrFormat)
	req.Decision = pb.Phase_ABORT
	_, err = terminal.BoundRequest(peersession.RequestBinding{Group: 1}, req)
	require.NoError(t, err)
}

func TestTimestampLookupRequestBounds(t *testing.T) {
	t.Parallel()
	binding := peersession.RequestBinding{Group: 1}
	method := lookupTimestampBindingMethod(binding.Group)
	const maxVersion = kv.TwoGroupHomeDecisionLookupVersion
	id := peerPrepareManifest().OperationId
	_, err := method.BoundRequest(binding, &pb.LookupTimestampBindingRequest{OperationId: id, HomeAdmissionVersion: maxVersion})
	require.NoError(t, err)
	_, err = method.BoundRequest(binding, &pb.LookupTimestampBindingRequest{OperationId: id, HomeAdmissionVersion: maxVersion + 1})
	require.ErrorIs(t, err, peersession.ErrFormat)
	_, err = method.BoundRequest(binding, &pb.LookupTimestampBindingRequest{OperationId: id[:15], HomeAdmissionVersion: maxVersion})
	require.ErrorIs(t, err, peersession.ErrFormat)
}

func TestTwoGroupPeerReplyProgress(t *testing.T) {
	t.Parallel()
	const group = 1
	const version = kv.TwoGroupPrepareEvidenceProbeVersion
	request := peersession.Message{Group: group}
	for _, tc := range []struct {
		method                    peersession.Method
		withoutIndex, withoutTerm proto.Message
	}{
		{proposeTwoGroupPrepareMethod(group),
			&pb.ProposeTwoGroupPrepareResponse{LeaderTerm: 2},
			&pb.ProposeTwoGroupPrepareResponse{CommitIndex: 3}},
		{verifyTwoGroupPrepareMethod(group),
			&pb.VerifyTwoGroupPrepareResponse{LeaderTerm: 2},
			&pb.VerifyTwoGroupPrepareResponse{AppliedIndex: 3}},
		{proposeTwoGroupTerminalMethod(group),
			&pb.ProposeTwoGroupTerminalResponse{LeaderTerm: 2},
			&pb.ProposeTwoGroupTerminalResponse{CommitIndex: 3}},
		{probeTwoGroupPrepareEvidenceMethod(group),
			&pb.ProbeTwoGroupPrepareEvidenceResponse{Version: version, GroupId: group, LeaderTerm: 2},
			&pb.ProbeTwoGroupPrepareEvidenceResponse{Version: version, GroupId: group, AppliedIndex: 3}},
	} {
		t.Run(tc.method.Name, func(t *testing.T) {
			_, err := tc.method.Reply(request, tc.withoutIndex)
			require.ErrorIs(t, err, peersession.ErrFormat, "missing index")
			_, err = tc.method.Reply(request, tc.withoutTerm)
			require.ErrorIs(t, err, peersession.ErrFormat, "missing leader term")
		})
	}
}
