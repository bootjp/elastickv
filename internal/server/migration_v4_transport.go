package server

import (
	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
)

func registerMigrationV4Server(gs grpc.ServiceRegistrar, migrationToken string) {
	// Protected bootstrap still requires an explicit peer-session method
	// descriptor before these RPCs can reach the adapter on native transports.
	pb.RegisterMigrationV4Server(gs, adapter.NewMigrationV4Server(migrationToken))
}

// Force the codec so a client-selected content subtype cannot bypass the V4
// check. The generated method handlers select the request type. Decoding here
// preserves the original protobuf bytes, including duplicate or unknown tags.
func migrationV4CodecOption(nativeTransport bool) grpc.ServerOption {
	base := encoding.GetCodecV2(grpcproto.Name)
	if nativeTransport {
		// Runtime-owned transports install StrictCodec for peer session frames.
		base = migrationV4PeerCodec{peersession.StrictCodec{}}
	}
	return grpc.ForceServerCodecV2(migrationV4Codec{base})
}

type migrationV4Codec struct {
	encoding.CodecV2
}

func (c migrationV4Codec) Unmarshal(data mem.BufferSlice, dst any) error {
	switch dst.(type) {
	case *pb.MigrationV4RetireSourceBracketRequest:
		if data.Len() > pb.MaxMigrationV4RetirementBytes {
			return errors.New("oversized migration v4 retirement")
		}
		return c.unmarshalV4(data, dst)
	case *pb.MigrationV4AuthenticatedHeader, *pb.MigrationV4Page, *pb.MigrationV4Seal:
		return c.unmarshalV4(data, dst)
	default:
		return errors.WithStack(c.CodecV2.Unmarshal(data, dst))
	}
}

func (c migrationV4Codec) unmarshalV4(data mem.BufferSlice, dst any) error {
	raw := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer raw.Free()
	msg, ok := dst.(proto.Message)
	if !ok {
		return errors.New("migration v4 codec destination is not a protobuf message")
	}
	return errors.WithStack(pb.UnmarshalMigrationV4(raw.ReadOnlyData(), msg))
}

type migrationV4PeerCodec struct {
	peersession.StrictCodec
}

func (c migrationV4PeerCodec) Marshal(src any) (mem.BufferSlice, error) {
	data, err := c.StrictCodec.Marshal(src)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return mem.BufferSlice{mem.SliceBuffer(data)}, nil
}

func (c migrationV4PeerCodec) Unmarshal(data mem.BufferSlice, dst any) error {
	raw := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer raw.Free()
	return errors.WithStack(c.StrictCodec.Unmarshal(raw.ReadOnlyData(), dst))
}
