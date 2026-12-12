package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// v4Staging is private even after seal. Its caller must independently establish
// the header's authority, both holds and the fenced cut. A seal proves contents,
// not promotion, and never changes the catalog or ordinary MVCC namespace.
type v4Staging struct {
	*v4AliasProjection
	job      []byte
	header   []byte
	identity *pb.MigrationV4JobHeader
}

func newV4Staging(raw []byte, verify func(*pb.MigrationV4AuthenticatedHeader) error) (*v4Staging, error) {
	var auth pb.MigrationV4AuthenticatedHeader
	if err := validateValueSize(raw); err != nil {
		return nil, err
	}
	if err := pb.UnmarshalMigrationV4(raw, &auth); err != nil {
		return nil, errors.Wrap(err, "decode authenticated header")
	}
	if verify == nil {
		return nil, ErrMigrationOwnership
	}
	if err := verify(proto.CloneOf(&auth)); err != nil {
		return nil, errors.Wrap(err, "verify v4 header")
	}
	p, err := newV4AliasProjection(auth.Header)
	if err != nil {
		return nil, err
	}
	return &v4Staging{p, v4JobKey(auth.Header), bytes.Clone(raw), auth.Header}, nil
}

func v4JobKey(h *pb.MigrationV4JobHeader) []byte {
	job := binary.BigEndian.AppendUint64([]byte("migration-v4/"), h.JobId)
	return binary.BigEndian.AppendUint64(job, h.BracketId)
}

// Both envelopes must be independently authorized by the caller. Retain the
// first proof for audit; only its canonical job header identifies this stream.
func (s *v4Staging) matchesHeader(raw []byte) bool {
	if bytes.Equal(raw, s.header) {
		return true
	}
	var stored pb.MigrationV4AuthenticatedHeader
	return pb.UnmarshalMigrationV4(raw, &stored) == nil && proto.Equal(stored.Header, s.identity)
}

func (s *v4Staging) key(kind byte, seq uint64) []byte {
	return v4MetadataKey(s.job, kind, seq)
}

func v4MetadataKey(job []byte, kind byte, seq uint64) []byte {
	return binary.BigEndian.AppendUint64(append(bytes.Clone(job), kind), seq)
}

var errV4Stream = errors.New("store: inconsistent migration v4 stream")

func (s *v4Staging) stageBoundedPage(ctx context.Context, st RaftControlMetadataStore, raw []byte, sourceDigest [32]byte, profile v4PageProfile, authenticated v4SourcePageEvidence) (*pb.MigrationV4PageAck, error) {
	if v4IndexedScope(ctx, st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	if len(raw) > maxSnapshotValueSize-sha256.Size {
		return nil, ErrValueTooLarge
	}
	digest := sha256.Sum256(raw)
	if digest != sourceDigest {
		return nil, errV4Stream
	}
	var page pb.MigrationV4Page
	if err := s.decodePage(raw, &page); err != nil {
		return nil, err
	}
	if err := s.storePage(ctx, st, &page, raw, digest, profile, authenticated); err != nil {
		return nil, err
	}
	return &pb.MigrationV4PageAck{HeaderDigest: page.HeaderDigest, Sequence: page.Sequence, PageDigest: digest[:]}, nil
}

func (s *v4Staging) storePage(ctx context.Context, st RaftControlMetadataStore, page *pb.MigrationV4Page, raw []byte, digest [sha256.Size]byte, profile v4PageProfile, authenticated v4SourcePageEvidence) error {
	limits, first, err := s.admissionProfile(ctx, st, page.Sequence, profile)
	if err != nil {
		return err
	}
	var last, count uint64
	if !first {
		last, count, err = s.progress(ctx, st)
		if err != nil {
			return err
		}
	}
	if len(raw) > limits.Bytes {
		return ErrInvalidExportBudget
	}
	if !first && page.Sequence <= last {
		// The original indexed admission authenticated the exact durable bytes.
		return s.replayPage(ctx, st, page, raw, digest, last, count)
	}
	if err := s.verifyPageEvidence(ctx, page, digest, limits, authenticated); err != nil {
		return err
	}
	if !first {
		if err := s.checkPrevious(ctx, st, page, last); err != nil {
			return err
		}
	}
	return s.appendPage(ctx, st, page, raw, digest, count, first, limits)
}

func (s *v4Staging) admissionProfile(ctx context.Context, st RaftControlMetadataStore, sequence uint64, authenticate v4PageProfile) (MigrationV4PageLimits, bool, error) {
	limits, err := s.readProfile(ctx, st)
	if !errors.Is(err, ErrKeyNotFound) {
		return limits, false, err
	}
	if sequence != 1 {
		return limits, false, errV4Stream
	}
	_, err = readV4Metadata(ctx, st, s.key('h', 0))
	if err == nil {
		// An existing stream without a profile lacks authenticated accounting.
		return limits, false, errV4Stream
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return limits, false, err
	}
	limits, err = s.authenticateProfile(ctx, authenticate)
	return limits, true, err
}

func (s *v4Staging) replayPage(ctx context.Context, st RaftControlMetadataStore, page *pb.MigrationV4Page, raw []byte, sourceDigest [sha256.Size]byte, last, count uint64) error {
	prev, err := readV4Metadata(ctx, st, s.key('p', page.Sequence))
	if err != nil {
		return err
	}
	if len(prev) < sha256.Size || !bytes.Equal(prev[:sha256.Size], sourceDigest[:]) || !bytes.Equal(prev[sha256.Size:], raw) {
		return errV4Stream
	}
	// Replacing progress records the retry's index without charging a new slot.
	return stageV4Metadata(ctx, st, s.key('n', 0), v4Progress(last, count))
}

func (s *v4Staging) checkPrevious(ctx context.Context, st RaftControlMetadataStore, page *pb.MigrationV4Page, last uint64) error {
	if page.Sequence-1 != last {
		return errV4Stream
	}
	prev, err := s.readPage(ctx, st, last)
	if err != nil {
		return err
	}
	if prev.Terminal || !proto.Equal(prev.NextCursor, page.PriorCursor) {
		return errV4Stream
	}
	return nil
}

func (s *v4Staging) appendPage(ctx context.Context, st RaftControlMetadataStore, page *pb.MigrationV4Page, raw []byte, sourceDigest [sha256.Size]byte, count uint64, first bool, limits MigrationV4PageLimits) error {
	// Charge the complete update before staging its first record.
	progressKey := s.key('n', 0)
	pageKey := s.key('p', page.Sequence)
	budget, err := v4AdmissionBudget(ctx, st, first)
	if err != nil {
		return err
	}
	if first {
		budget.add(len(s.key('h', 0)), len(s.header))
		budget.add(len(s.key('l', 0)), v4ProfileBytes)
		budget.add(len(progressKey), v4ProgressBytes)
	}
	budget.add(len(pageKey), len(raw)+sha256.Size)
	var directoryKey []byte
	if len(page.OrderedEvents.Events) > 0 {
		count++
		directoryKey = s.directoryKey(count)
		budget.add(len(directoryKey), v4SequenceBytes)
	}
	if err := budget.err(); err != nil {
		return err
	}
	if first {
		if err := s.stageProfile(ctx, st, limits); err != nil {
			return err
		}
	}
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	// Retain the independently supplied page digest with the canonical bytes.
	// The terminal stream digest alone does not cover scan-only cursors.
	record := append(bytes.Clone(sourceDigest[:]), raw...)
	if err := stageV4Metadata(ctx, st, pageKey, record); err != nil {
		return err
	}
	return stageV4PageProgress(ctx, st, progressKey, directoryKey, page.Sequence, count)
}

func stageV4PageProgress(ctx context.Context, st RaftControlMetadataStore, progressKey, directoryKey []byte, sequence, count uint64) error {
	if directoryKey != nil {
		if err := stageV4Metadata(ctx, st, directoryKey, binary.BigEndian.AppendUint64(nil, sequence)); err != nil {
			return err
		}
	}
	return stageV4Metadata(ctx, st, progressKey, v4Progress(sequence, count))
}

const (
	v4SequenceBytes = 8
	v4ProgressBytes = v4SequenceBytes + v4SequenceBytes
)

func v4Progress(sequence, nonempty uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, sequence), nonempty)
}

// Header digest binds the route interval and ownership generation. Empty scan
// pages remain in the proof chain but have no slot in the lookup directory.
func (s *v4Staging) directoryKey(slot uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte("migration-v4-index/"), s.headerDigest[:]...), slot)
}

func (s *v4Staging) progress(ctx context.Context, st RaftControlMetadataStore) (uint64, uint64, error) {
	b, err := readV4Metadata(ctx, st, s.key('n', 0))
	if err != nil {
		return 0, 0, err
	}
	if len(b) != v4ProgressBytes || binary.BigEndian.Uint64(b) == 0 || binary.BigEndian.Uint64(b[v4SequenceBytes:]) > binary.BigEndian.Uint64(b) {
		return 0, 0, errV4Stream
	}
	return binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[v4SequenceBytes:]), nil
}

func (s *v4Staging) decodePage(raw []byte, p *pb.MigrationV4Page) error {
	if err := pb.UnmarshalMigrationV4(raw, p); err != nil {
		return errors.Wrap(err, "decode migration page")
	}
	if !bytes.Equal(p.HeaderDigest, s.headerDigest[:]) {
		return errV4Stream
	}
	if !s.validCursor(p.PriorCursor) || !s.validCursor(p.NextCursor) {
		return errV4Stream
	}
	return s.checkPageEvents(p)
}

func (s *v4Staging) validCursor(c *pb.MigrationV4Cursor) bool {
	return c == nil || bytes.Compare(c.RawKey, s.start) >= 0 && bytes.Compare(c.RawKey, s.end) < 0
}

func (s *v4Staging) checkPageEvents(p *pb.MigrationV4Page) error {
	key, ts := p.PriorCursor.GetRawKey(), p.PriorCursor.GetOriginalTs()
	for _, e := range p.OrderedEvents.Events {
		if !s.validEvent(e) || e.OriginalTs > s.cut || bytes.Equal(key, e.RawKey) && ts <= s.floor {
			return errV4Stream
		}
		key, ts = e.RawKey, e.OriginalTs
	}
	if c := p.NextCursor; c != nil && bytes.Equal(c.RawKey, key) && c.OriginalTs < ts && ts <= s.floor {
		return errV4Stream
	}
	return nil
}

func (s *v4Staging) readPage(ctx context.Context, st RaftControlMetadataStore, seq uint64) (*pb.MigrationV4Page, error) {
	b, err := readV4Metadata(ctx, st, s.key('p', seq))
	if err != nil {
		return nil, err
	}
	if len(b) < sha256.Size {
		return nil, errV4Stream
	}
	raw := b[sha256.Size:]
	digest := sha256.Sum256(raw)
	if !bytes.Equal(b[:sha256.Size], digest[:]) {
		return nil, errV4Stream
	}
	p := new(pb.MigrationV4Page)
	if err = s.decodePage(raw, p); err != nil {
		return nil, err
	}
	if p.Sequence != seq {
		return nil, errV4Stream
	}
	return p, nil
}

// computeV4Seal hashes the concatenation of repeated event fields. This is
// exactly the encoding of one MigrationV4Events independent of pagination.
func computeV4Seal(p *v4AliasProjection, next func(uint64, *pb.MigrationV4Cursor) (*pb.MigrationV4Page, error)) (*pb.MigrationV4Seal, error) {
	h := sha256.New()
	seal := &pb.MigrationV4Seal{HeaderDigest: bytes.Clone(p.headerDigest[:]), RangeEnd: bytes.Clone(p.end)}
	var prior *pb.MigrationV4Cursor
	for seq := uint64(1); seq != 0; seq++ {
		page, err := next(seq, prior)
		if err != nil {
			return nil, err
		}
		if page.Sequence != seq || !proto.Equal(page.PriorCursor, prior) {
			return nil, errV4Stream
		}
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(page.OrderedEvents)
		if err != nil {
			return nil, errors.Wrap(err, "marshal seal events")
		}
		if _, err := h.Write(raw); err != nil {
			return nil, errors.Wrap(err, "hash seal events")
		}
		seal.EventCount += uint64(len(page.OrderedEvents.Events))
		if page.Terminal {
			seal.TerminalSequence = seq
			seal.StreamDigest = h.Sum(nil)
			return seal, nil
		}
		prior = page.NextCursor
	}
	return nil, errV4Stream
}

func (s *v4Staging) stageSeal(ctx context.Context, st RaftControlMetadataStore, raw []byte) error {
	if v4IndexedScope(ctx, st) == nil {
		return ErrRaftControlScopeRequired
	}
	if err := validateValueSize(raw); err != nil {
		return err
	}
	var expected pb.MigrationV4Seal
	if err := pb.UnmarshalMigrationV4(raw, &expected); err != nil {
		return errors.Wrap(err, "decode migration seal")
	}
	if _, err := s.verifySeal(ctx, st, &expected); err != nil {
		return err
	}
	key := s.key('s', 0)
	old, err := readV4Metadata(ctx, st, key)
	if err == nil {
		if !bytes.Equal(old, raw) {
			return errV4Stream
		}
		return stageV4Metadata(ctx, st, key, raw)
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	budget, err := v4AdmissionBudget(ctx, st, true)
	if err != nil {
		return err
	}
	budget.add(len(key), len(raw))
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func (s *v4Staging) verifySeal(ctx context.Context, st RaftControlMetadataStore, expected *pb.MigrationV4Seal) (uint64, error) {
	last, count, err := s.progress(ctx, st)
	if err != nil {
		return 0, err
	}
	if last != expected.TerminalSequence {
		return 0, errV4Stream
	}
	header, err := readV4Metadata(ctx, st, s.key('h', 0))
	if err != nil {
		return 0, err
	}
	if !s.matchesHeader(header) {
		return 0, errV4Stream
	}
	if _, err := s.readProfile(ctx, st); err != nil {
		return 0, err
	}
	var nonempty uint64
	actual, err := computeV4Seal(s.v4AliasProjection, func(seq uint64, _ *pb.MigrationV4Cursor) (*pb.MigrationV4Page, error) {
		return s.sealPage(ctx, st, seq, last, &nonempty)
	})
	if err != nil {
		return 0, err
	}
	if nonempty != count || !proto.Equal(expected, actual) {
		return 0, errors.Wrap(errV4Stream, "terminal seal mismatch")
	}
	return count, nil
}

func (s *v4Staging) directoryPage(ctx context.Context, st RaftControlMetadataStore, slot uint64) (uint64, error) {
	b, err := readV4Metadata(ctx, st, s.directoryKey(slot))
	if err != nil {
		return 0, err
	}
	if len(b) != v4SequenceBytes || binary.BigEndian.Uint64(b) == 0 {
		return 0, errV4Stream
	}
	return binary.BigEndian.Uint64(b), nil
}

// sourceSeal is computed independently by each source apply member over its
// own held view. A previously imported source must supply the scoped view.
func (s *v4Staging) sourceSeal(ctx context.Context, source v4ProjectionSource, limits v4ProjectionLimits) (*pb.MigrationV4Seal, error) {
	switch owner := source.(type) {
	case RaftControlMetadataStore:
		if v4IndexedScope(ctx, owner) == nil {
			return nil, ErrRaftControlScopeRequired
		}
	case *v4PrivateView:
		if scope := v4IndexedScope(ctx, owner.st); scope == nil || scope != v4IndexedScope(owner.ctx, owner.st) {
			return nil, ErrRaftControlScopeRequired
		}
	default:
		return nil, ErrRaftControlScopeRequired
	}
	return computeV4Seal(s.v4AliasProjection, func(seq uint64, prior *pb.MigrationV4Cursor) (*pb.MigrationV4Page, error) {
		return s.page(ctx, source, seq, prior, limits)
	})
}

func readV4Metadata(ctx context.Context, st RaftControlMetadataStore, key []byte) ([]byte, error) {
	value, err := st.ReadRaftControlMetadata(ctx, key)
	return value, errors.Wrap(err, "read migration v4 metadata")
}

func stageV4Metadata(ctx context.Context, st RaftControlMetadataStore, key, value []byte) error {
	return errors.Wrap(st.StageRaftControlMetadata(ctx, key, value), "stage migration v4 metadata")
}

func (s *v4Staging) validEvent(e *pb.MigrationV4Event) bool {
	delta := ExtractLegacyListUserKeyFromDelta(e.RawKey)
	if delta == nil {
		return false
	}
	if e.Kind == v4Value {
		return s.owns(v4ValueRoute(e))
	}
	return s.owns(ExtractListUserKey(e.RawKey)) || s.owns(delta)
}

func (s *v4Staging) sealPage(ctx context.Context, st RaftControlMetadataStore, seq, last uint64, nonempty *uint64) (*pb.MigrationV4Page, error) {
	if seq > last {
		return nil, errV4Stream
	}
	page, err := s.readPage(ctx, st, seq)
	if err != nil {
		return nil, err
	}
	if len(page.OrderedEvents.Events) > 0 {
		(*nonempty)++
		slot, err := s.directoryPage(ctx, st, *nonempty)
		if err != nil {
			return nil, err
		}
		if slot != seq {
			return nil, errV4Stream
		}
	}
	return page, nil
}
