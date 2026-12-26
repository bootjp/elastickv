package adapter

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestMigrationV4TransportPreservesNativeFrameDecoder(t *testing.T) {
	codec := migrationV4Codec{migrationV4PeerCodec{}}
	valid := []byte{0x0a, 0x01, 0x01}
	var frame wire.Frame
	require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(valid)}, &frame))
	require.Equal(t, []byte{1}, frame.Body)
	duplicate := append(bytes.Clone(valid), valid...)
	require.Error(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(duplicate)}, &frame))
}

func TestMigrationV4TransportValidatesSourceRetirement(t *testing.T) {
	t.Parallel()
	codec := migrationV4Codec{encoding.GetCodecV2(grpcproto.Name)}
	digest := bytes.Repeat([]byte{1}, sha256.Size)
	request := &pb.MigrationV4RetireSourceBracketRequest{
		SourceGroupId: 12345, SourceLineage: digest, JobId: 222, BracketId: ^uint64(0),
		ActivationDigest: digest, ManifestDigest: digest, HeaderDigest: digest, ReceiptDigest: digest,
	}
	raw := transferBytes(t, request)
	var got pb.MigrationV4RetireSourceBracketRequest
	require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(raw)}, &got))
	require.True(t, proto.Equal(request, &got))

	for end := range raw {
		err := codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(raw[:end])}, new(pb.MigrationV4RetireSourceBracketRequest))
		require.Error(t, err, "accepted truncated request at byte %d", end)
	}

	// Repeat only the first field so the size check cannot mask duplicate tags.
	_, _, size := protowire.ConsumeField(raw)
	require.Positive(t, size)
	duplicate := mem.BufferSlice{mem.SliceBuffer(raw[:size]), mem.SliceBuffer(raw)}
	require.LessOrEqual(t, duplicate.Len(), pb.MaxMigrationV4RetirementBytes)
	require.ErrorContains(t, codec.Unmarshal(duplicate, &got), "noncanonical migration v4 encoding")

	oversized := mem.BufferSlice{mem.SliceBuffer(make([]byte, pb.MaxMigrationV4RetirementBytes+1))}
	require.ErrorContains(t, codec.Unmarshal(oversized, &got), "oversized migration v4 retirement")
}
