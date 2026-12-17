package kv

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4TransferFrame(t *testing.T) {
	d, _ := projectionDecision(t)
	binding := store.V4TransferBinding{Decision: d, SourceReceipt: []byte("left"), TargetReceipt: []byte("right")}
	for _, c := range []V4TransferCommand{
		{Op: V4OpenTarget},
		{Op: V4ExportSource, Sequence: 1, Digest: [32]byte{1}},
		{Op: V4AppendTarget, Payload: []byte("page"), Witness: []byte("source")},
		{Op: V4SealTarget, Payload: []byte("seal")},
	} {
		c.Binding, c.Header = binding, []byte("header")
		frame, err := c.MarshalFrame()
		require.NoError(t, err)
		require.NoError(t, ValidateRouteFrame(frame))
		got, err := decodeV4Transfer(frame)
		require.NoError(t, err)
		require.Equal(t, c, got)
		require.Error(t, ValidateRouteFrame(append(frame, ' ')))
		require.Error(t, ValidateRouteFrame(append(frame[:len(frame)-1], []byte(`,"other":0}`)...)))
		require.Error(t, (&kvFSM{}).stageV4Transfer(t.Context(), frame))
	}
	for _, c := range []V4TransferCommand{
		{Op: V4OpenTarget, Payload: []byte("page")},
		{Op: V4ExportSource, Sequence: 2, Digest: [32]byte{1}},
		{Op: V4ExportSource, Sequence: 1},
		{Op: V4AppendTarget, Payload: []byte("no witness")},
		{Op: V4SealTarget, Payload: []byte("seal"), Witness: []byte("not a page")},
		{},
	} {
		c.Binding, c.Header = binding, []byte("header")
		_, err := c.MarshalFrame()
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
	}
}
