package etcd

import (
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

func decodeMVCCWALSaveEntry(data []byte) (*raftpb.Entry, error) {
	if entry, ok := canonicalWALSaveEntry(data); ok {
		return entry, nil
	}
	return unmarshalBaselineWALEntry(data)
}

// canonicalWALSaveEntry recognizes the ordered encoding of raftpb.Entry.
// The native WAL decoder owns a separate Record.Data allocation per record,
// so the returned entry can keep that allocation without copying its payload.
func canonicalWALSaveEntry(data []byte) (*raftpb.Entry, bool) {
	const (
		typeTag  = 8
		termTag  = 16
		indexTag = 24
	)
	kind, hasKind, data := consumeWALSaveScalar(data, typeTag)
	term, hasTerm, data := consumeWALSaveScalar(data, termTag)
	index, hasIndex, data := consumeWALSaveScalar(data, indexTag)
	payload, ok := consumeWALSavePayload(data)
	if !ok {
		return nil, false
	}

	// Keep the optional values together instead of allocating each pointer.
	result := &struct {
		entry       raftpb.Entry
		term, index uint64
		kind        raftpb.EntryType
	}{term: term, index: index}
	if hasKind {
		switch kind {
		case uint64(raftpb.EntryNormal):
			result.kind = raftpb.EntryNormal
		case uint64(raftpb.EntryConfChange):
			result.kind = raftpb.EntryConfChange
		case uint64(raftpb.EntryConfChangeV2):
			result.kind = raftpb.EntryConfChangeV2
		default:
			return nil, false
		}
		result.entry.Type = &result.kind
	}
	if hasTerm {
		result.entry.Term = &result.term
	}
	if hasIndex {
		result.entry.Index = &result.index
	}
	result.entry.Data = payload
	return &result.entry, true
}

// Leave an invalid encoding unread so the final payload check rejects the
// fast path and the standard protobuf decoder handles it.
func consumeWALSaveScalar(data []byte, tag byte) (value uint64, present bool, rest []byte) {
	if len(data) == 0 || data[0] != tag {
		return 0, false, data
	}
	value, n := protowire.ConsumeVarint(data[1:])
	if n < 0 || n != protowire.SizeVarint(value) {
		return 0, false, data
	}
	return value, true, data[n+1:]
}

func consumeWALSavePayload(data []byte) ([]byte, bool) {
	const dataTag = 34
	if len(data) == 0 {
		return nil, true
	}
	if data[0] != dataTag {
		return nil, false
	}
	data = data[1:]
	value, n := protowire.ConsumeBytes(data)
	if n < 0 || n != len(data) || n-len(value) != protowire.SizeVarint(uint64(len(value))) {
		return nil, false
	}
	return value[:len(value):len(value)], true
}
