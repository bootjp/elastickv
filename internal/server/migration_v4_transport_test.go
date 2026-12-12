package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/peersession/wire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type migrationV4Call struct {
	method  string
	request proto.Message
	reply   proto.Message
}

func migrationV4TestCalls(t *testing.T) []migrationV4Call {
	t.Helper()
	header := &pb.MigrationV4JobHeader{
		JobId: 1, BracketId: 2, SourceGroupId: 3, TargetGroupId: 4,
		SourceLineage: bytes.Repeat([]byte{1}, sha256.Size), TargetLineage: bytes.Repeat([]byte{2}, sha256.Size),
		SourceConfigurationIndex: 5, TargetConfigurationIndex: 6,
		OwnershipGeneration: "generation", DescriptorDigest: bytes.Repeat([]byte{3}, sha256.Size),
		SourceHoldId: bytes.Repeat([]byte{4}, sha256.Size), TargetHoldId: bytes.Repeat([]byte{5}, sha256.Size),
		HistoryFloor: 7, FencedCut: 8,
	}
	headerWire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(header)
	require.NoError(t, err)
	digest := sha256.Sum256(headerWire)
	empty := sha256.Sum256(nil)
	return []migrationV4Call{
		{pb.MigrationV4_RetireSourceBracket_FullMethodName, &pb.MigrationV4RetireSourceBracketRequest{
			JobId: header.JobId, BracketId: header.BracketId, SourceGroupId: header.SourceGroupId, SourceLineage: header.SourceLineage,
			ActivationDigest: digest[:], ManifestDigest: digest[:], HeaderDigest: digest[:], ReceiptDigest: digest[:],
		}, &pb.MigrationV4RetireSourceBracketResult{}},
		{pb.MigrationV4_OpenJob_FullMethodName, &pb.MigrationV4AuthenticatedHeader{Header: header, AuthorityProof: []byte("caller-supplied proof")}, &pb.MigrationV4HeaderAck{}},
		{pb.MigrationV4_StagePage_FullMethodName, &pb.MigrationV4Page{HeaderDigest: digest[:], Sequence: 1, Terminal: true, EventDigest: empty[:], OrderedEvents: &pb.MigrationV4Events{}}, &pb.MigrationV4PageAck{}},
		{pb.MigrationV4_SealBracket_FullMethodName, &pb.MigrationV4Seal{HeaderDigest: digest[:], TerminalSequence: 1, StreamDigest: empty[:]}, &pb.MigrationV4SealAck{}},
	}
}

func TestMigrationV4TransportAdmission(t *testing.T) {
	const token = "dedicated-migration-token"
	for _, tc := range []struct {
		name, configured, sent string
		tls                    bool
		want                   codes.Code
	}{
		{name: "no bearer", configured: token, tls: true, want: codes.Unauthenticated},
		{name: "wrong bearer", configured: token, sent: "admin-token", tls: true, want: codes.Unauthenticated},
		{name: "no configured bearer", sent: token, tls: true, want: codes.Unauthenticated},
		{name: "plaintext with bearer", configured: token, sent: token, want: codes.Unauthenticated},
		{name: "authenticated with no replicated authority", configured: token, sent: token, tls: true, want: codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := migrationV4TestConn(t, tc.configured, tc.tls)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if tc.sent != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tc.sent)
			}
			for _, call := range migrationV4TestCalls(t) {
				err := conn.Invoke(ctx, call.method, call.request, call.reply)
				require.Equal(t, tc.want, status.Code(err), "%s: %v", call.method, err)
				if tc.want == codes.Unavailable {
					require.Contains(t, status.Convert(err).Message(), "replicated activation")
				}
				require.Zero(t, proto.Size(call.reply), call.method)
			}
		})
	}
}

func TestMigrationV4TransportRejectsNoncanonicalWire(t *testing.T) {
	const token = "dedicated-migration-token"
	conn := migrationV4TestConn(t, token, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	for _, call := range migrationV4TestCalls(t) {
		t.Run(call.method, func(t *testing.T) {
			raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(call.request)
			require.NoError(t, err)
			// Repeat the first field, which ordinary protobuf decoding accepts.
			_, _, fieldLen := protowire.ConsumeField(raw)
			require.Positive(t, fieldLen)
			duplicate := append(bytes.Clone(raw[:fieldLen]), raw...)
			decoded := call.request.ProtoReflect().New().Interface()
			require.NoError(t, proto.Unmarshal(duplicate, decoded))
			require.True(t, proto.Equal(call.request, decoded))

			err = conn.Invoke(ctx, call.method, duplicate, call.reply, grpc.ForceCodec(migrationV4RawTestCodec{}))
			require.Equal(t, codes.Internal, status.Code(err), "%v", err)
			require.Contains(t, status.Convert(err).Message(), "noncanonical migration v4 encoding")
			require.Zero(t, proto.Size(call.reply))
		})
	}
}

func migrationV4TestConn(t *testing.T, token string, tls bool) *grpc.ClientConn {
	t.Helper()
	opts := raftRuntimeServerOptions(nil, nodeauth.AdminGRPCInterceptors{MigrationToken: token, MigrationReady: func(context.Context) error {
		return nil
	}})
	clientCreds := insecure.NewCredentials()
	if tls {
		cert, key := writeSelfSignedCert(t)
		serverCreds, err := credentials.NewServerTLSFromFile(cert, key)
		require.NoError(t, err)
		opts = append(opts, grpc.Creds(serverCreds))
		clientCreds, err = credentials.NewClientTLSFromFile(cert, "localhost")
		require.NoError(t, err)
	}
	gs := grpc.NewServer(opts...)
	registerMigrationV4Server(gs, token)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(listener) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///localhost", grpc.WithTransportCredentials(clientCreds), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

type migrationV4RawTestCodec struct{}

func (migrationV4RawTestCodec) Name() string { return "v4-raw-test" }
func (migrationV4RawTestCodec) Marshal(v any) ([]byte, error) {
	raw, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("raw test codec expected bytes, got %T", v)
	}
	return raw, nil
}
func (migrationV4RawTestCodec) Unmarshal(raw []byte, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("raw test codec expected protobuf message, got %T", v)
	}
	if err := proto.Unmarshal(raw, msg); err != nil {
		return fmt.Errorf("raw test codec: %w", err)
	}
	return nil
}

func TestMigrationV4TransportPreservesNativeFrameDecoder(t *testing.T) {
	codec := migrationV4Codec{migrationV4PeerCodec{}}
	valid := []byte{0x0a, 0x01, 0x01}
	var frame wire.Frame
	require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(valid)}, &frame))
	require.Equal(t, []byte{1}, frame.Body)
	duplicate := append(bytes.Clone(valid), valid...)
	require.Error(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(duplicate)}, &frame))
}
