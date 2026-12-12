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

func TestMVCCPromotionJSONGrantBudgets(t *testing.T) {
	cert := make([]byte, mvccPromotionCertificateSignedSize+ed25519.SignatureSize)
	maxCerts := (maxMVCCPromotionWireBytes - mvccPromotionWireHeaderSize) / len(cert)
	grants := make([][]byte, maxCerts)
	for i := range grants {
		grants[i] = cert
	}
	for _, tc := range []struct {
		name  string
		frame mvccPeerWireContext
		limit int
		valid bool
	}{
		{"at peer limit", mvccPeerWireContext{Grants: grants[:2]}, 2, true},
		{"over peer limit", mvccPeerWireContext{Grants: grants[:2]}, 1, false},
		{"at byte limit", mvccPeerWireContext{Promotion: cert, Grants: grants[1:]}, maxCerts, true},
		{"promotion counts against bytes", mvccPeerWireContext{Promotion: cert, Grants: grants}, maxCerts, false},
		{"oversized single grant", mvccPeerWireContext{Grants: [][]byte{make([]byte, len(cert)+1)}}, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := decodeMVCCPeerFrame(encodePromotionTestFrame(t, tc.frame), tc.limit)
			if !tc.valid {
				require.ErrorIs(t, err, errMVCCPeerParticipation)
				require.Empty(t, frame.Grants)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.frame.Grants, frame.Grants)
			require.Equal(t, tc.frame.Promotion, frame.Promotion)
		})
	}

	// With the peer limit held fixed, rejected suffixes must not allocate
	// one byte slice per element before the count check.
	allocations := func(count int) float64 {
		wire := encodePromotionTestFrame(t, mvccPeerWireContext{Grants: grants[:count]})
		return testing.AllocsPerRun(20, func() { _, _ = decodeMVCCPeerFrame(wire, 1) })
	}
	// Race builds may drop pooled JSON scanner state. Allow fixed decoder
	// overhead while ruling out an allocation for each of the 62 extra grants.
	require.LessOrEqual(t, allocations(64), allocations(2)+16)
}

func TestMVCCPromotionJSONOversizedElementAllocationBytes(t *testing.T) {
	certSize := mvccPromotionCertificateSignedSize + ed25519.SignatureSize
	limit := (maxMVCCPromotionWireBytes - mvccPromotionWireHeaderSize) / certSize
	// One element fits inside the aggregate allowance for this roster.
	wire := encodePromotionTestFrame(t, mvccPeerWireContext{Grants: [][]byte{make([]byte, 256<<10)}})
	_, err := decodeMVCCPeerFrame(wire, limit)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			_, _ = decodeMVCCPeerFrame(wire, limit)
		}
	})
	t.Logf("rejecting %d encoded bytes allocated %d B/op", len(wire), result.AllocedBytesPerOp())
	require.Less(t, result.AllocedBytesPerOp(), int64(32<<10))
}

func TestMVCCPromotionJSONGrantEncodings(t *testing.T) {
	cert := make([]byte, mvccPromotionCertificateSignedSize+ed25519.SignatureSize)
	encoded, err := json.Marshal(cert)
	require.NoError(t, err)
	escaped := bytes.ReplaceAll(encoded, []byte("A"), []byte(`\u0041`))
	numeric := append([]byte{'['}, bytes.Repeat([]byte("0, "), len(cert)-1)...)
	numeric = append(numeric, '0', ']')
	wire := append([]byte(mvccPeerPromotionContextMagic+`{"Grants":[`), escaped...)
	wire = append(wire, ',', '\n')
	wire = append(wire, numeric...)
	wire = append(wire, ']', '}')

	frame, err := decodeMVCCPeerFrame(wire, 2)
	require.NoError(t, err)
	require.Equal(t, [][]byte{cert, cert}, frame.Grants)
}
