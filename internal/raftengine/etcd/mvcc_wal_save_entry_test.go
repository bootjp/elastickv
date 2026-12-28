package etcd

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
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
		if len(decoded.Data) > 0 {
			require.Same(t, &wire[len(wire)-len(decoded.Data)], &decoded.Data[0])
		}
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
		checkWALSaveEncoding(t, wire)
	})
}

func TestMVCCWALSaveEntryProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		entry := new(raftpb.Entry)
		if rapid.Bool().Draw(t, "hasType") {
			entry.Type = rapid.SampledFrom([]raftpb.EntryType{raftpb.EntryNormal, raftpb.EntryConfChange, raftpb.EntryConfChangeV2}).Draw(t, "kind").Enum()
		}
		if rapid.Bool().Draw(t, "hasTerm") {
			entry.Term = proto.Uint64(rapid.Uint64().Draw(t, "term"))
		}
		if rapid.Bool().Draw(t, "hasIndex") {
			entry.Index = proto.Uint64(rapid.Uint64().Draw(t, "index"))
		}
		if rapid.Bool().Draw(t, "hasData") {
			entry.Data = rapid.SliceOfN(rapid.Byte(), 0, 512).Draw(t, "data")
		}
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(entry)
		require.NoError(t, err)
		_, ok := canonicalWALSaveEntry(wire)
		require.True(t, ok)
		checkWALSaveEncoding(t, wire)
		checkWALSaveEncoding(t, rapid.SliceOfN(rapid.Byte(), 0, 128).Draw(t, "arbitrary"))
	})
}

func checkWALSaveEncoding(t require.TestingT, wire []byte) {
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
}
