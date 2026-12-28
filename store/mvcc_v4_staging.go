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

// MaxV4JobID keeps binary bracket keys disjoint from the textual V4
// control families that share their top-level namespace.
const MaxV4JobID = uint64(1)<<56 - 1

func validV4JobID(job uint64) bool {
	return job != 0 && job <= MaxV4JobID
}

const (
	v4BracketPrefix   = "migration-v4/"
	v4PageIndexPrefix = "migration-v4-index/"
)

func v4JobKey(h *v4.JobHeader) []byte {
	job := binary.BigEndian.AppendUint64([]byte(v4BracketPrefix), h.JobID)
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
	if !v4IndexedScope(t.ctx, t.st).active() {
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
	budget, err := v4JobAdmissionBudget(ctx, st, s.identity.JobID, s.identity.BracketID, true, 0)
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
	if err := stageV4Metadata(ctx, st, reservationKey, make([]byte, sealBytes)); err != nil {
		return err
	}
	if err := s.stageProfile(ctx, st, limits); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, s.key('n', 0), v4Progress(0, 0))
}

func (s *v4Staging) replayPage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, sourceDigest [sha256.Size]byte, last, count uint64) error {
	prev, err := readV4Metadata(ctx, st, s.key('p', page.Sequence))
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

func (s *v4Staging) appendPage(ctx context.Context, st RaftControlMetadataStore, page *v4.Page, raw []byte, sourceDigest [sha256.Size]byte, count uint64) error {
	if err := s.checkSuccessorBudget(ctx, st, page); err != nil {
		return err
	}
	// Charge the complete update before staging its first record.
	progressKey := s.key('n', 0)
	pageKey := s.key('p', page.Sequence)
	// A reservation has the same key length and slot cost as a page. Only
	// this bracket can exchange it for its next page, including after restart.
	terminalKey := s.key('t', 0)
	budget, hasReservation, err := pageAdmissionBudget(ctx, st, s.identity.JobID, s.identity.BracketID, terminalKey, len(raw)+sha256.Size)
	if err != nil {
		return err
	}
	if !budget.allowsV4Page(page) {
		return ErrInvalidExportBudget
	}
	nextBytes := s.successorRecordBytes(page)
	if nextBytes > 0 {
		budget.add(len(terminalKey), nextBytes)
	}
	var directoryKey []byte
	if len(page.OrderedEvents.Events) > 0 {
		count++
		directoryKey = s.directoryKey(count)
		budget.add(len(directoryKey), v4SequenceBytes)
	}
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	if err := stageTerminalReservation(ctx, st, terminalKey, nextBytes, hasReservation); err != nil {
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

func (b v4ControlBudget) allowsV4Page(page *v4.Page) bool {
	return b.maxPages == 0 || page.Sequence < b.maxPages || (page.Sequence == b.maxPages && page.Terminal)
}

func pageAdmissionBudget(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, key []byte, recordBytes int) (v4ControlBudget, bool, error) {
	reserved, err := readV4Metadata(ctx, st, key)
	found := err == nil
	if !found && !errors.Is(err, ErrKeyNotFound) {
		return v4ControlBudget{}, false, err
	}
	budget, err := v4JobAdmissionBudget(ctx, st, job, bracket, false, int64(max(0, len(reserved)-recordBytes)))
	if err != nil {
		return budget, false, err
	}
	if found {
		budget.remainingBytes += int64(len(reserved)) - int64(recordBytes)
	} else {
		budget.add(len(key), recordBytes)
	}
	return budget, found, nil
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
	return binary.BigEndian.AppendUint64(append([]byte(v4PageIndexPrefix), s.headerDigest[:]...), slot)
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
func readV4Metadata(ctx context.Context, st RaftControlMetadataStore, key []byte) ([]byte, error) {
	value, err := st.ReadRaftControlMetadata(ctx, key)
	return value, errors.Wrap(err, "read migration v4 metadata")
}

type v4MetadataScope struct{}

func stageV4Metadata(ctx context.Context, st RaftControlMetadataStore, key, value []byte) error {
	ctx = context.WithValue(ctx, v4MetadataScope{}, true)
	return errors.Wrap(st.StageRaftControlMetadata(ctx, key, value), "stage migration v4 metadata")
}
