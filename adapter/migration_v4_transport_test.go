package adapter

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"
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
