package migrationv4

import (
	"bytes"
	"crypto/sha256"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// StoredPageEvents checks the page identity and the exact serialized event
// list. The cursor fields are optional and must precede the digest.
func StoredPageEvents(raw []byte, header [sha256.Size]byte, sequence uint64) (indexed, valid bool) {
	const (
		headerField      = 171
		sequenceField    = 172
		eventDigestField = 176
		eventsField      = 177
		eventField       = 161
	)
	r := storedReferenceReader(raw)
	if !bytes.Equal(r.digest(headerField), header[:]) || !r.matchesID(sequenceField, sequence) || !r.consumeCursors() {
		return false, false
	}
	want := r.digest(eventDigestField)
	if !r.tag(eventsField, protowire.BytesType) {
		return false, false
	}
	list, n := protowire.ConsumeBytes(r)
	sum := sha256.Sum256(list)
	if n != len(r) || n != protowire.SizeBytes(len(list)) || !bytes.Equal(want, sum[:]) {
		return false, false
	}
	items := storedReferenceReader(list)
	for len(items) != 0 {
		if items.nonempty(eventField) == nil {
			return false, false
		}
	}
	return len(list) != 0, true
}

func (r *storedReferenceReader) consumeCursors() bool {
	const (
		prior    = 173
		next     = 174
		terminal = 175
	)
	if field, _, _ := protowire.ConsumeTag(*r); field == prior && r.nonempty(prior) == nil {
		return false
	}
	if field, _, _ := protowire.ConsumeTag(*r); field == next {
		return r.nonempty(next) != nil
	}
	return r.matchesID(terminal, 1)
}

// Persisted MigrationV4AuthenticatedHeader and MigrationV4JobHeader tags.
const (
	storedHeaderField        = 101
	storedProofField         = 102
	storedJobField           = 111
	storedSourceField        = 112
	storedSourceLineageField = 113
	storedTargetField        = 114
	storedTargetLineageField = 115
	storedGenerationField    = 116
	storedDescriptorField    = 117
	storedSourceConfigField  = 118
	storedTargetConfigField  = 119
	storedBracketField       = 120
	storedRouteStartField    = 121
	storedRouteEndField      = 122
	storedPhysicalStartField = 123
	storedPhysicalEndField   = 124
	storedSourceHoldField    = 125
	storedTargetHoldField    = 126
	storedFloorField         = 127
	storedCutField           = 128
)

// StoredJobHeader returns the original canonical bytes for profile binding.
// Like MatchesStoredRetirement, this checks persisted structure, not authority.
func StoredJobHeader(envelope []byte) (raw []byte, job, bracket uint64) {
	r := storedReferenceReader(envelope)
	raw = r.nonempty(storedHeaderField)
	if raw == nil || r.nonempty(storedProofField) == nil || len(r) != 0 {
		return nil, 0, 0
	}
	h := storedReferenceReader(raw)
	job = h.id(storedJobField)
	if job == 0 || !h.validParticipants() {
		return nil, 0, 0
	}
	bracket = h.id(storedBracketField)
	if bracket == 0 || !h.validInterval(storedRouteStartField, storedRouteEndField) || !h.validInterval(storedPhysicalStartField, storedPhysicalEndField) || !h.validHolds() {
		return nil, 0, 0
	}
	return raw, job, bracket
}

func (r *storedReferenceReader) nonempty(field protowire.Number) []byte {
	if !r.tag(field, protowire.BytesType) {
		return nil
	}
	v, n := protowire.ConsumeBytes(*r)
	if len(v) == 0 || n != protowire.SizeBytes(len(v)) {
		return nil
	}
	*r = (*r)[n:]
	return v
}

func (r *storedReferenceReader) validParticipants() bool {
	source := r.id(storedSourceField)
	if source == 0 || r.nonempty(storedSourceLineageField) == nil {
		return false
	}
	target := r.id(storedTargetField)
	if target == 0 || target == source || r.nonempty(storedTargetLineageField) == nil {
		return false
	}
	generation := r.nonempty(storedGenerationField)
	return generation != nil && utf8.Valid(generation) && r.validConfiguration()
}

func (r *storedReferenceReader) validConfiguration() bool {
	return r.digest(storedDescriptorField) != nil && r.id(storedSourceConfigField) != 0 && r.id(storedTargetConfigField) != 0
}

func (r *storedReferenceReader) validInterval(start, end protowire.Number) bool {
	// Both endpoints are optional. A present empty field is noncanonical.
	var endpoints [2][]byte
	for i, field := range [2]protowire.Number{start, end} {
		n, _, _ := protowire.ConsumeTag(*r)
		if n == field {
			endpoints[i] = r.nonempty(n)
			if endpoints[i] == nil {
				return false
			}
		}
	}
	return endpoints[1] == nil || bytes.Compare(endpoints[0], endpoints[1]) < 0
}

func (r *storedReferenceReader) validHolds() bool {
	if r.nonempty(storedSourceHoldField) == nil || r.nonempty(storedTargetHoldField) == nil {
		return false
	}
	floor := r.id(storedFloorField)
	return floor != 0 && floor <= r.id(storedCutField) && len(*r) == 0
}
