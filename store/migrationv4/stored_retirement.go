package migrationv4

import (
	"bytes"
	"crypto/sha256"

	"google.golang.org/protobuf/encoding/protowire"
)

// MatchesStoredRetirement checks the immutable reference in version-retirement/v1
// before a selector compiler or a source authority is installed. Even an engine
// which cannot apply a V4 retirement must distinguish a corrupt record from a
// valid, unsupported one. These field numbers belong to the persisted format.
// New Raft requests are decoded and validated at the KV boundary.
func MatchesStoredRetirement(raw []byte, slot string, job, group uint64) bool {
	const (
		sourceGroup = 211
		lineage     = 212
		jobID       = 213
		bracket     = 214
		activation  = 215
		receipt     = 218
	)
	r := storedReferenceReader(raw)
	if !r.matchesID(sourceGroup, group) {
		return false
	}
	source := r.digest(lineage)
	var zero [sha256.Size]byte
	if source == nil || bytes.Equal(source, zero[:]) || !r.matchesID(jobID, job) {
		return false
	}
	id := r.id(bracket)
	if id == 0 {
		return false
	}
	for field := protowire.Number(activation); field <= receipt; field++ {
		if r.digest(field) == nil {
			return false
		}
	}
	ref := RetirementReference{SourceGroupID: group, JobID: job, BracketID: id, SourceLineage: source}
	return len(r) == 0 && ref.SlotID() == slot
}

type storedReferenceReader []byte

func (r *storedReferenceReader) matchesID(field protowire.Number, want uint64) bool {
	return want != 0 && r.id(field) == want
}

func (r *storedReferenceReader) tag(field protowire.Number, kind protowire.Type) bool {
	number, typ, n := protowire.ConsumeTag(*r)
	if number != field || typ != kind || n != protowire.SizeTag(field) {
		return false
	}
	*r = (*r)[n:]
	return true
}

func (r *storedReferenceReader) id(field protowire.Number) uint64 {
	if !r.tag(field, protowire.VarintType) {
		return 0
	}
	value, n := protowire.ConsumeVarint(*r)
	if n != protowire.SizeVarint(value) {
		return 0
	}
	*r = (*r)[n:]
	return value
}

func (r *storedReferenceReader) digest(field protowire.Number) []byte {
	if !r.tag(field, protowire.BytesType) {
		return nil
	}
	value, n := protowire.ConsumeBytes(*r)
	if len(value) != sha256.Size || n != protowire.SizeBytes(sha256.Size) {
		return nil
	}
	*r = (*r)[n:]
	return value
}
