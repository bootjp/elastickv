package kv

import (
	"bytes"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestIsAppendBatchPayloadFreshReorderedFields(t *testing.T) {
	req := freshAppendPut()
	normal := proposalTurnTestFrame(t, []byte{raftEncodeSingle}, req)
	body := normal[1:]
	first, _, size := protowire.ConsumeField(body)
	require.Positive(t, size)

	// Move every occurrence of the first field to the end in wire order.
	// Repeated mutations retain their order whichever field comes first.
	frame := []byte{raftEncodeSingle}
	var moved []byte
	for len(body) > 0 {
		number, _, n := protowire.ConsumeField(body)
		require.Positive(t, n)
		if number == first {
			moved = append(moved, body[:n]...)
		} else {
			frame = append(frame, body[:n]...)
		}
		body = body[n:]
	}
	frame = append(frame, moved...)
	require.NotEqual(t, normal, frame)
	var decoded pb.Request
	require.NoError(t, proto.Unmarshal(frame[1:], &decoded))
	require.True(t, proto.Equal(req, &decoded))

	before := bytes.Clone(frame)
	require.True(t, (*kvFSM)(nil).IsAppendBatchPayload(frame))
	require.Equal(t, before, frame)
}
