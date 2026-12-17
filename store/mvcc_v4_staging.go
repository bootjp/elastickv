package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// v4Staging is private even after seal. Its caller must independently establish
// the header's authority, both holds and the fenced cut. A seal proves contents,
// not promotion, and never changes the catalog or ordinary MVCC namespace.
type v4Staging struct {
	*v4AliasProjection
	job      []byte
	header   []byte
	identity *v4.JobHeader
}

func v4JobKey(h *v4.JobHeader) []byte {
	job := binary.BigEndian.AppendUint64([]byte("migration-v4/"), h.JobID)
	return binary.BigEndian.AppendUint64(job, h.BracketID)
}

// Both envelopes must be independently authorized by the caller. Retain the
// first proof for audit; only its canonical job header identifies this stream.
func (s *v4Staging) matchesHeader(raw []byte) bool {
	if bytes.Equal(raw, s.header) {
		return true
	}
	var stored v4.AuthenticatedHeader
	return s.codec.DecodeAuthenticatedHeader(raw, &stored) == nil && s.codec.EqualJobHeaders(stored.Header, s.identity)
}

func (s *v4Staging) key(kind byte, seq uint64) []byte {
	return v4MetadataKey(s.job, kind, seq)
}

func v4MetadataKey(job []byte, kind byte, seq uint64) []byte {
	return binary.BigEndian.AppendUint64(append(bytes.Clone(job), kind), seq)
}

var errV4Stream = errors.New("store: inconsistent migration v4 stream")

// StageHeader reserves this target slot before any pages arrive. The caller
// may acknowledge the digest only after the enclosing Raft entry commits.
func (t *MigrationV4Transfer) StageHeader() ([sha256.Size]byte, error) {
	if t.source != nil {
		return [sha256.Size]byte{}, ErrMigrationOwnership
	}
	if v4IndexedScope(t.ctx, t.st) == nil {
		return [sha256.Size]byte{}, ErrRaftControlScopeRequired
	}
	s := t.job
	limits, err := s.authenticateProfile(t.ctx, t.authority.PageProfile)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	if err := s.checkTerminalBudget(limits, 0, nil); err != nil {
		return [sha256.Size]byte{}, err
	}
	if err := s.reserveHeader(t.ctx, t.st, limits); err != nil {
		return [sha256.Size]byte{}, err
	}
	return s.headerDigest, nil
}

func (s *v4Staging) reserveHeader(ctx context.Context, st RaftControlMetadataStore, limits MigrationV4PageLimits) error {
	header, err := readV4Metadata(ctx, st, s.key('h', 0))
	if err == nil {
		stored, err := s.readProfile(ctx, st)
		if err != nil {
			return err
		}
		if !s.matchesHeader(header) || limits != stored {
			return errV4Stream
		}
		last, count, err := s.progress(ctx, st)
		if err != nil {
			return err
		}
		return stageV4Metadata(ctx, st, s.key('n', 0), v4Progress(last, count))
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	return s.createHeader(ctx, st, limits)
}

func (s *v4Staging) createHeader(ctx context.Context, st RaftControlMetadataStore, limits MigrationV4PageLimits) error {
	reservationKey := s.key('r', 0)
	for _, key := range [][]byte{s.key('l', 0), s.key('n', 0), s.key('p', 1), s.key('s', 0), reservationKey, s.key('t', 0)} {
		if _, err := readV4Metadata(ctx, st, key); !errors.Is(err, ErrKeyNotFound) {
			return errors.Join(errV4Stream, err)
		}
	}
	budget, err := v4AdmissionBudget(ctx, st, true)
	if err != nil {
		return err
	}
	budget.add(len(s.key('h', 0)), len(s.header))
	budget.add(len(s.key('l', 0)), v4ProfileBytes)
	budget.add(len(s.key('n', 0)), v4ProgressBytes)
	sealBytes := v4SealReservationBytes(len(s.end))
	budget.add(len(reservationKey), sealBytes)
	terminalKey := s.key('t', 0)
	firstBytes := s.terminalRecordBytes(1, nil)
	budget.add(len(terminalKey), firstBytes)
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	if err := stageTerminalReservation(ctx, st, terminalKey, firstBytes, false); err != nil {
		return err
	}
	if err := s.stageReservedProfile(ctx, st, limits); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, s.key('n', 0), v4Progress(0, 0))
}

func (s *v4Staging) stageReservedProfile(ctx context.Context, st RaftControlMetadataStore, limits MigrationV4PageLimits) error {
	if err := stageV4Metadata(ctx, st, s.key('r', 0), make([]byte, v4SealReservationBytes(len(s.end)))); err != nil {
		return err
	}
	return s.stageProfile(ctx, st, limits)
}

func (s *v4Staging) stageBoundedPage(ctx context.Context, st RaftControlMetadataStore, raw []byte, sourceDigest [32]byte, profile v4PageProfile, authenticated v4SourcePageEvidence) (*v4.PageAck, error) {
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
	var page v4.Page
	if err := s.decodePage(raw, &page); err != nil {
		return nil, err
	}
	if err := s.storePage(ctx, st, &page, raw, digest, profile, authenticated); err != nil {
		return nil, err
	}
	return &v4.PageAck{HeaderDigest: page.HeaderDigest, Sequence: page.Sequence, PageDigest: digest[:]}, nil
}

func (s *v4Staging) storePage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, digest [sha256.Size]byte, profile v4PageProfile, authenticated v4SourcePageEvidence) error {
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

func (s *v4Staging) replayPage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, sourceDigest [sha256.Size]byte, last, count uint64) error {
	prev, err := s.readBulk(ctx, st, s.key('p', page.Sequence))
	if err != nil {
		return err
	}
	if len(prev) < sha256.Size || !bytes.Equal(prev[:sha256.Size], sourceDigest[:]) || !bytes.Equal(prev[sha256.Size:], raw) {
		return errV4Stream
	}
	if err := s.checkSuccessorBudget(ctx, st, page); err != nil {
		return err
	}
	// Replacing progress records the retry's index without charging a new slot.
	return stageV4Metadata(ctx, st, s.key('n', 0), v4Progress(last, count))
}

func (s *v4Staging) checkPrevious(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, last uint64) error {
	if page.Sequence-1 != last {
		return errV4Stream
	}
	prev, err := s.readPage(ctx, st, last)
	if err != nil {
		return err
	}
	if prev.Terminal || !prev.NextCursor.Equal(page.PriorCursor) {
		return errV4Stream
	}
	return nil
}

func (s *v4Staging) appendPage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, sourceDigest [sha256.Size]byte, count uint64, first bool, limits MigrationV4PageLimits) error {
	if page.NextCursor != nil {
		if err := s.checkTerminalBudget(limits, page.Sequence, page.NextCursor); err != nil {
			return err
		}
	}
	if err := s.persistPage(ctx, st, page, raw, sourceDigest, count, first, limits); err != nil {
		return err
	}
	return s.stageTargetSealProgress(ctx, st, page, sourceDigest, limits)
}

func (s *v4Staging) persistPage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, sourceDigest [sha256.Size]byte, count uint64, first bool, limits MigrationV4PageLimits) error {
	// Charge the complete update before staging its first record.
	progressKey := s.key('n', 0)
	pageKey := s.key('p', page.Sequence)
	terminalKey := s.key('t', 0)
	budget, reserved, err := pageAdmissionBudget(ctx, st, terminalKey, len(raw)+sha256.Size, first)
	if err != nil {
		return err
	}
	if first {
		budget.add(len(s.key('h', 0)), len(s.header))
		budget.add(len(s.key('l', 0)), v4ProfileBytes)
		budget.add(len(progressKey), v4ProgressBytes)
		budget.add(len(s.key('r', 0)), v4SealReservationBytes(len(s.end)))
	}
	dedicated, err := s.appendLayout(ctx, st, &budget, page.Sequence)
	if err != nil {
		return err
	}
	nextBytes, err := s.chargePage(&budget, page, dedicated, reserved, len(raw)+sha256.Size)
	if err != nil {
		return err
	}
	if dedicated {
		pageKey = v4DataKey(pageKey)
	}
	var directoryKey []byte
	if len(page.OrderedEvents.Events) > 0 {
		count++
		directoryKey = budget.bulkKey(s.directoryKey(count), v4SequenceBytes, dedicated)
	}
	if err := s.stagePageAdmission(ctx, st, budget, page.Sequence, sourceDigest, dedicated, directoryKey != nil, first, limits); err != nil {
		return err
	}
	if err := stageTerminalReservation(ctx, st, terminalKey, nextBytes, reserved != nil); err != nil {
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

func (s *v4Staging) stagePageAdmission(ctx context.Context, st RaftControlMetadataStore, budget v4ControlBudget, sequence uint64, digest [sha256.Size]byte, dedicated, indexed, first bool, limits MigrationV4PageLimits) error {
	if err := budget.err(); err != nil {
		return err
	}
	if first {
		if err := s.stageReservedProfile(ctx, st, limits); err != nil {
			return err
		}
	}
	return s.stagePageLedger(ctx, st, budget, dedicated, sequence, digest, indexed)
}

func pageAdmissionBudget(ctx context.Context, st RaftControlMetadataStore, key []byte, recordBytes int, first bool) (v4ControlBudget, []byte, error) {
	reserved, err := readV4Metadata(ctx, st, key)
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return v4ControlBudget{}, nil, err
	}
	budget, err := v4AdmissionBudgetWithCredit(ctx, st, first, int64(max(0, len(reserved)-recordBytes)))
	// Exchange the first reservation for either the dedicated layout
	// commitment or a control-backed page, before charging either one.
	if err == nil && reserved != nil {
		if first || len(reserved) == 0 {
			return budget, nil, errV4Stream
		}
		budget.records++
		budget.remainingBytes += int64(v4ControlFieldPairBytes + len(key) + len(reserved))
	}
	return budget, reserved, err
}

func (s *v4Staging) chargePage(budget *v4ControlBudget, page *v4.Page, dedicated bool, reserved []byte, recordBytes int) (int, error) {
	if reserved != nil && dedicated && page.Sequence != 1 {
		return 0, errV4Stream
	}
	if dedicated {
		return 0, nil
	}
	key := s.key('t', 0)
	budget.add(len(key), recordBytes)
	next := s.successorRecordBytes(page)
	if next > 0 {
		budget.add(len(key), next)
	}
	return next, budget.err()
}

func stageTerminalReservation(ctx context.Context, st RaftControlMetadataStore, key []byte, size int, reserved bool) error {
	if size > 0 {
		return stageV4Metadata(ctx, st, key, make([]byte, size))
	}
	if !reserved {
		return nil
	}
	return errors.Wrap(st.DeleteRaftControlMetadata(context.WithValue(ctx, v4MetadataScope{}, true), key), "consume migration v4 terminal page reservation")
}

func (s *v4Staging) successorRecordBytes(page *v4.Page) int {
	if page.NextCursor == nil {
		return 0
	}
	return s.terminalRecordBytes(page.Sequence+1, page.NextCursor)
}

func (s *v4Staging) terminalRecordBytes(sequence uint64, prior *v4.Cursor) int {
	emptyDigest := sha256.Sum256(nil)
	terminal := v4.Page{
		HeaderDigest: s.headerDigest[:], Sequence: sequence, PriorCursor: prior,
		Terminal: true, EventDigest: emptyDigest[:], OrderedEvents: &v4.Events{},
	}
	return sha256.Size + s.codec.PageSize(&terminal)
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
	if len(b) != v4ProgressBytes || binary.BigEndian.Uint64(b[v4SequenceBytes:]) > binary.BigEndian.Uint64(b) {
		return 0, 0, errV4Stream
	}
	return binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[v4SequenceBytes:]), nil
}

func (s *v4Staging) decodePage(raw []byte, p *v4.Page) error {
	if err := s.codec.DecodePage(raw, p); err != nil {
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

func (s *v4Staging) validCursor(c *v4.Cursor) bool {
	return c == nil || bytes.Compare(c.RawKey, s.start) >= 0 && bytes.Compare(c.RawKey, s.end) < 0
}

func (s *v4Staging) checkPageEvents(p *v4.Page) error {
	key, ts := p.PriorCursor.Key(), p.PriorCursor.Timestamp()
	for _, e := range p.OrderedEvents.Events {
		if !s.validEvent(e) || e.OriginalTS > s.cut || s.belowAnchor(key, ts, e.RawKey) {
			return errV4Stream
		}
		key, ts = e.RawKey, e.OriginalTS
	}
	if c := p.NextCursor; c != nil && c.OriginalTS < ts && s.belowAnchor(key, ts, c.RawKey) {
		return errV4Stream
	}
	return nil
}

func (s *v4Staging) belowAnchor(key []byte, ts uint64, next []byte) bool {
	return ts != 0 && ts <= s.floor && bytes.Equal(key, next)
}

func (s *v4Staging) readPage(ctx context.Context, st RaftControlMetadataStore, seq uint64) (*v4.Page, error) {
	b, err := s.readBulk(ctx, st, s.key('p', seq))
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
	p := new(v4.Page)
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
func computeV4Seal(p *v4AliasProjection, next func(uint64, *v4.Cursor) (*v4.Page, error)) (*v4.Seal, error) {
	h := sha256.New()
	seal := &v4.Seal{HeaderDigest: bytes.Clone(p.headerDigest[:]), RangeEnd: bytes.Clone(p.end)}
	var prior *v4.Cursor
	for seq := uint64(1); seq != 0; seq++ {
		page, err := next(seq, prior)
		if err != nil {
			return nil, err
		}
		if page.Sequence != seq || !page.PriorCursor.Equal(prior) {
			return nil, errV4Stream
		}
		raw, err := p.codec.EncodeEvents(page.OrderedEvents)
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
	var expected v4.Seal
	if err := s.codec.DecodeSeal(raw, &expected); err != nil {
		return errors.Wrap(err, "decode migration seal")
	}
	if _, err := s.verifySeal(ctx, st, &expected); err != nil {
		return err
	}
	transfer := MigrationV4Transfer{ctx: ctx, st: st, job: s}
	return transfer.persistProjectedSeal(raw)
}

func (s *v4Staging) verifySeal(ctx context.Context, st RaftControlMetadataStore, expected *v4.Seal) (uint64, error) {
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
	actual, err := computeV4Seal(s.v4AliasProjection, func(seq uint64, _ *v4.Cursor) (*v4.Page, error) {
		return s.sealPage(ctx, st, seq, last, &nonempty)
	})
	if err != nil {
		return 0, err
	}
	if nonempty != count || !expected.Equal(actual) {
		return 0, errors.Wrap(errV4Stream, "terminal seal mismatch")
	}
	return count, nil
}

func (s *v4Staging) directoryPage(ctx context.Context, st RaftControlMetadataStore, slot uint64) (uint64, error) {
	b, err := s.readBulk(ctx, st, s.directoryKey(slot))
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
func (s *v4Staging) sourceSeal(ctx context.Context, source v4ProjectionSource, limits v4ProjectionLimits) (*v4.Seal, error) {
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
	return computeV4Seal(s.v4AliasProjection, func(seq uint64, prior *v4.Cursor) (*v4.Page, error) {
		return s.page(ctx, source, seq, prior, limits)
	})
}

func readV4Metadata(ctx context.Context, st RaftControlMetadataStore, key []byte) ([]byte, error) {
	value, err := st.ReadRaftControlMetadata(ctx, key)
	return value, errors.Wrap(err, "read migration v4 metadata")
}

type v4MetadataScope struct{}

func stageV4Metadata(ctx context.Context, st RaftControlMetadataStore, key, value []byte) error {
	ctx = context.WithValue(ctx, v4MetadataScope{}, true)
	return errors.Wrap(st.StageRaftControlMetadata(ctx, key, value), "stage migration v4 metadata")
}

func (s *v4Staging) validEvent(e *v4.Event) bool {
	delta := ExtractLegacyListUserKeyFromDelta(e.RawKey)
	if delta == nil {
		return false
	}
	if e.Kind == v4Value {
		return s.owns(v4ValueRoute(e))
	}
	return s.owns(ExtractListUserKey(e.RawKey)) || s.owns(delta)
}

func (s *v4Staging) sealPage(ctx context.Context, st RaftControlMetadataStore, seq, last uint64, nonempty *uint64) (*v4.Page, error) {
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
