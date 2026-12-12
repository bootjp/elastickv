package proto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/cockroachdb/errors"
	pb "google.golang.org/protobuf/proto"
)

// Retirement requests carry only fixed-size references and four scalar IDs.
const MaxMigrationV4RetirementBytes = 256

// UnmarshalMigrationV4 decodes original RPC bytes using the message type chosen
// by the v4 method. On error dst is unusable. Invoke before ordinary protobuf
// decoding loses duplicate tags and other wire-level distinctions. This checks
// structure and internal consistency only. Authentication, descriptor derivation,
// header lookup and comparison to durable page/seal progress belong to the caller.
func UnmarshalMigrationV4(raw []byte, dst pb.Message) error {
	if dst == nil || !dst.ProtoReflect().IsValid() {
		return errors.New("missing migration v4 destination")
	}
	switch dst.(type) {
	case *MigrationV4RetireSourceBracketRequest, *MigrationV4RetireSourceBracketResult:
		if len(raw) > MaxMigrationV4RetirementBytes {
			return errors.New("oversized migration v4 retirement")
		}
	}
	// Discarding unknowns makes them fail the byte comparison at any depth.
	if err := (pb.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, dst); err != nil {
		return errors.WithStack(err)
	}
	canonical, err := (pb.MarshalOptions{Deterministic: true}).Marshal(dst)
	if err != nil {
		return errors.WithStack(err)
	}
	if !bytes.Equal(canonical, raw) {
		return errors.New("noncanonical migration v4 encoding")
	}
	return validateV4Message(dst)
}

func validateV4Message(dst pb.Message) error {
	switch m := dst.(type) {
	case *MigrationV4JobHeader:
		return m.validate()
	case *MigrationV4RetireSourceBracketRequest:
		return m.validate()
	case *MigrationV4AuthenticatedHeader:
		return m.validate()
	case *MigrationV4Page:
		return m.validate()
	case *MigrationV4Seal:
		return m.validate()
	default:
		return validateV4Result(dst)
	}
}

func validateV4Result(dst pb.Message) error {
	switch m := dst.(type) {
	case *MigrationV4RetireSourceBracketResult:
		id, err := hex.DecodeString(m.RetirementId)
		return validateV4DigestOrSequence(m, err == nil && validV4Digests(id) && m.RetirementId == strings.ToLower(m.RetirementId) && m.Epoch != 0)
	case *MigrationV4HeaderAck:
		return validateV4DigestOrSequence(m, validV4Digests(m.HeaderDigest))
	case *MigrationV4PageAck:
		return validateV4DigestOrSequence(m, m.Sequence > 0 && validV4Digests(m.HeaderDigest, m.PageDigest))
	case *MigrationV4SealAck:
		return validateV4DigestOrSequence(m, validV4Digests(m.HeaderDigest, m.SealDigest))
	default:
		return fmt.Errorf("unexpected migration v4 RPC message %T", dst)
	}
}

func (m *MigrationV4RetireSourceBracketRequest) validate() error {
	if m.SourceGroupId == 0 || m.JobId == 0 || m.BracketId == 0 ||
		len(m.SourceLineage) != sha256.Size || bytes.Equal(m.SourceLineage, make([]byte, sha256.Size)) {
		return errors.New("invalid migration v4 source retirement identity")
	}
	return validateV4DigestOrSequence(m, validV4Digests(m.ActivationDigest, m.ManifestDigest, m.HeaderDigest, m.ReceiptDigest))
}

func (m *MigrationV4AuthenticatedHeader) validate() error {
	if len(m.AuthorityProof) == 0 || m.Header == nil {
		return errors.New("missing migration v4 header or proof")
	}
	return m.Header.validate()
}

func (m *MigrationV4Seal) validate() error {
	emptyDigest := sha256.Sum256(nil) // Empty MigrationV4Events has zero encoded bytes.
	if m.EventCount == 0 && !bytes.Equal(m.StreamDigest, emptyDigest[:]) {
		return errors.New("invalid migration v4 empty stream digest")
	}
	return validateV4DigestOrSequence(m, m.TerminalSequence > 0 && validV4Digests(m.HeaderDigest, m.StreamDigest))
}

func validateV4DigestOrSequence(m pb.Message, valid bool) error {
	if !valid {
		return fmt.Errorf("invalid migration v4 digest or sequence in %T", m)
	}
	return nil
}

func validV4Digests(digests ...[]byte) bool {
	for _, digest := range digests {
		if len(digest) != sha256.Size {
			return false
		}
	}
	return true
}

func (h *MigrationV4JobHeader) validate() error {
	if !h.validIdentity() {
		return errors.New("incomplete migration v4 job or group identity")
	}
	if !h.validScope() {
		return errors.New("invalid migration v4 scope")
	}
	if len(h.SourceHoldId) == 0 || len(h.TargetHoldId) == 0 || h.HistoryFloor == 0 || h.HistoryFloor > h.FencedCut {
		return errors.New("invalid migration v4 hold or cut")
	}
	return nil
}

func (h *MigrationV4JobHeader) validIdentity() bool {
	return h.JobId != 0 && h.BracketId != 0 && h.SourceGroupId != 0 && h.TargetGroupId != 0 && h.SourceGroupId != h.TargetGroupId &&
		len(h.SourceLineage) > 0 && len(h.TargetLineage) > 0 && h.SourceConfigurationIndex != 0 && h.TargetConfigurationIndex != 0
}

func (h *MigrationV4JobHeader) validScope() bool {
	return h.OwnershipGeneration != "" && validV4Digests(h.DescriptorDigest) &&
		validV4Range(h.RouteStart, h.RouteEnd) && validV4Range(h.PhysicalStart, h.PhysicalEnd)
}

func validV4Range(start, end []byte) bool {
	return len(end) == 0 || bytes.Compare(start, end) < 0
}

func v4Before(key []byte, ts uint64, other []byte, otherTS uint64) bool {
	cmp := bytes.Compare(key, other)
	return cmp < 0 || (cmp == 0 && ts > otherTS)
}

func (p *MigrationV4Page) validate() error {
	if !validV4Digests(p.HeaderDigest, p.EventDigest) || p.OrderedEvents == nil {
		return errors.New("missing migration v4 page digest or events")
	}
	if err := p.validateCursors(); err != nil {
		return err
	}
	if err := p.validateEvents(); err != nil {
		return err
	}
	return p.validateEventDigest()
}

func (p *MigrationV4Page) validateCursors() error {
	if p.Sequence == 0 || (p.Sequence == 1) != (p.PriorCursor == nil) || p.Terminal != (p.NextCursor == nil) {
		return errors.New("invalid migration v4 sequence or cursor presence")
	}
	if !validV4Cursor(p.PriorCursor) || !validV4Cursor(p.NextCursor) {
		return errors.New("invalid migration v4 scan position")
	}
	prior, next := p.PriorCursor, p.NextCursor
	if prior != nil && next != nil && !v4Before(prior.RawKey, prior.OriginalTs, next.RawKey, next.OriginalTs) {
		return errors.New("migration v4 cursor did not advance")
	}

	return nil
}

func validV4Cursor(c *MigrationV4Cursor) bool {
	return c == nil || (len(c.RawKey) > 0 && c.OriginalTs != 0)
}

func (p *MigrationV4Page) validateEvents() error {
	lastKey, lastTS := p.PriorCursor.GetRawKey(), p.PriorCursor.GetOriginalTs()
	for _, e := range p.OrderedEvents.Events {
		if len(e.GetRawKey()) == 0 || e.OriginalTs == 0 || !v4Before(lastKey, lastTS, e.RawKey, e.OriginalTs) {
			return errors.New("invalid or unordered migration v4 event identity")
		}
		if err := e.validatePayload(); err != nil {
			return err
		}
		lastKey, lastTS = e.RawKey, e.OriginalTs
	}
	if next := p.NextCursor; next != nil && v4Before(next.RawKey, next.OriginalTs, lastKey, lastTS) {
		return errors.New("migration v4 event beyond page cursor")
	}
	return nil
}

func (e *MigrationV4Event) validatePayload() error {
	switch e.Kind {
	case MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE:
		if e.Payload == nil {
			return errors.New("missing migration v4 value payload")
		}
	case MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE, MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT:
		if e.Payload != nil || e.ExpireAt != 0 {
			return errors.New("unexpected migration v4 payload or expiry")
		}
	case MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_UNSPECIFIED:
		fallthrough
	default:
		return fmt.Errorf("unknown migration v4 event kind %d", e.Kind)
	}
	return nil
}

func (p *MigrationV4Page) validateEventDigest() error {
	wire, err := (pb.MarshalOptions{Deterministic: true}).Marshal(p.OrderedEvents)
	if err != nil {
		return errors.WithStack(err)
	}
	digest := sha256.Sum256(wire)
	if !bytes.Equal(p.EventDigest, digest[:]) {
		return errors.New("migration v4 event digest mismatch")
	}
	return nil
}
