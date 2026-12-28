package etcd

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALSaveEntryCanonical(t *testing.T) {
	for _, entry := range []*raftpb.Entry{
		{},
		{Term: proto.Uint64(0), Index: proto.Uint64(0), Data: []byte{}},
		{Term: proto.Uint64(1), Index: proto.Uint64(42), Data: []byte("payload")},
		{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(1), Index: proto.Uint64(42)},
		{Type: raftpb.EntryConfChange.Enum(), Term: proto.Uint64(1), Index: proto.Uint64(42)},
		{Type: raftpb.EntryConfChangeV2.Enum(), Term: proto.Uint64(^uint64(0)), Index: proto.Uint64(^uint64(0))},
	} {
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(entry)
		require.NoError(t, err)
		decoded, ok := canonicalWALSaveEntry(wire)
		require.True(t, ok)
		require.True(t, proto.Equal(entry, decoded))
		require.Equal(t, len(decoded.Data), cap(decoded.Data))
		encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(decoded)
		require.NoError(t, err)
		require.True(t, bytes.Equal(wire, encoded))
	}
}

func FuzzMVCCWALSaveEntry(f *testing.F) {
	for _, wire := range [][]byte{
		nil,
		{8, 0, 16, 1, 24, 1, 34, 1, 'x'},
		{16, 0, 24, 0, 34, 0},
		{24, 1, 16, 1},
		{16, 1, 16, 2, 24, 1},
		{16, 0x81, 0, 24, 1},
		{8, 127, 16, 1},
		{40, 1, 34, 0},
		{34, 2, 'x'},
		{34, 0x80},
	} {
		f.Add(wire)
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		want := new(raftpb.Entry)
		wantErr := proto.Unmarshal(wire, want)
		got, gotErr := decodeMVCCWALSaveEntry(wire)
		require.Equal(t, wantErr == nil, gotErr == nil)
		if wantErr != nil {
			return
		}
		require.True(t, proto.Equal(want, got))
		marshal := proto.MarshalOptions{Deterministic: true}
		wantWire, err := marshal.Marshal(want)
		require.NoError(t, err)
		gotWire, err := marshal.Marshal(got)
		require.NoError(t, err)
		require.True(t, bytes.Equal(wantWire, gotWire))
	})
}
