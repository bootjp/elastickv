package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// MigrationV4PageEvidence contains the canonical page digest and the ordered
// positions charged by the source that did not emit events. This includes
// skipped positions on terminal pages, which have no wire cursor.
type MigrationV4PageEvidence struct {
	Digest  [sha256.Size]byte
	Skipped []*v4.Cursor
	// SkippedKinds, when supplied, authenticates the value kind at each
	// corresponding Skipped position. A split base/delta route requires it.
	SkippedKinds []MigrationV4SkippedKind
}

type MigrationV4SkippedKind uint8

const (
	MigrationV4SkipUnspecified MigrationV4SkippedKind = iota
	MigrationV4SkipBaseValue
	MigrationV4SkipDeltaValue
	MigrationV4SkipTombstone
)

type v4SourcePageEvidence func(context.Context, [sha256.Size]byte, uint64, MigrationV4PageLimits) (MigrationV4PageEvidence, error)

type v4PageProfile func(context.Context, [sha256.Size]byte) (MigrationV4PageLimits, error)

func (s *v4Staging) authenticateProfile(ctx context.Context, profile v4PageProfile) (MigrationV4PageLimits, error) {
	if profile == nil {
		return MigrationV4PageLimits{}, errors.Wrap(ErrMigrationOwnership, "missing authenticated v4 page profile")
	}
	limits, err := profile(ctx, s.headerDigest)
	if err != nil {
		return MigrationV4PageLimits{}, errors.Wrap(err, "authenticate v4 page profile")
	}
	if !limits.valid() {
		return MigrationV4PageLimits{}, ErrInvalidExportBudget
	}
	return limits, nil
}

const v4ProfileBytes = sha256.Size + 4*v4SequenceBytes

func (s *v4Staging) checkSuccessorBudget(ctx context.Context, st RaftControlMetadataStore, page *v4.Page) error {
	// Every decoded nonterminal page carries a next cursor.
	if page.NextCursor == nil {
		return nil
	}
	limits, err := s.readProfile(ctx, st)
	if err != nil {
		return err
	}
	return s.checkTerminalBudget(limits, page.Sequence, page.NextCursor)
}

func (s *v4Staging) checkTerminalBudget(limits MigrationV4PageLimits, previous uint64, prior *v4.Cursor) error {
	if previous == math.MaxUint64 {
		return ErrInvalidExportBudget
	}
	emptyDigest := sha256.Sum256(nil)
	terminal := v4.Page{
		HeaderDigest: s.headerDigest[:], Sequence: previous + 1, PriorCursor: prior,
		Terminal: true, EventDigest: emptyDigest[:], OrderedEvents: &v4.Events{},
	}
	if s.codec.PageSize(&terminal) > limits.Bytes {
		return ErrInvalidExportBudget
	}
	return nil
}

func (s *v4Staging) encodeProfile(limits MigrationV4PageLimits) ([]byte, error) {
	raw := bytes.Clone(s.headerDigest[:])
	for _, limit := range []int{limits.ScanRows, limits.Rows, limits.KeyBytes, limits.Bytes} {
		if limit <= 0 {
			return nil, ErrInvalidExportBudget
		}
		raw = binary.BigEndian.AppendUint64(raw, uint64(limit))
	}
	return raw, nil
}

func (s *v4Staging) stageProfile(ctx context.Context, st RaftControlMetadataStore, limits MigrationV4PageLimits) error {
	profile, err := s.encodeProfile(limits)
	if err != nil {
		return err
	}
	if err := stageV4Metadata(ctx, st, s.key('h', 0), s.header); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, s.key('l', 0), profile)
}

func (s *v4Staging) readProfile(ctx context.Context, st RaftControlMetadataStore) (MigrationV4PageLimits, error) {
	raw, err := readV4Metadata(ctx, st, s.key('l', 0))
	if err != nil {
		return MigrationV4PageLimits{}, err
	}
	return decodeV4Profile(raw, s.headerDigest)
}

func decodeV4Profile(raw []byte, digest [sha256.Size]byte) (MigrationV4PageLimits, error) {
	if len(raw) != v4ProfileBytes || !bytes.Equal(raw[:sha256.Size], digest[:]) {
		return MigrationV4PageLimits{}, errV4Stream
	}
	var limits MigrationV4PageLimits
	for i, dst := range []*int{&limits.ScanRows, &limits.Rows, &limits.KeyBytes, &limits.Bytes} {
		value := binary.BigEndian.Uint64(raw[sha256.Size+i*v4SequenceBytes:])
		if value == 0 || value > math.MaxInt {
			return MigrationV4PageLimits{}, errV4Stream
		}
		*dst = int(value)
	}
	return limits, nil
}

func (s *v4Staging) verifyPageEvidence(ctx context.Context, page *v4.Page, digest [sha256.Size]byte, limits MigrationV4PageLimits, authenticate v4SourcePageEvidence) error {
	if authenticate == nil {
		return errors.Wrap(ErrMigrationOwnership, "missing authenticated v4 page scan evidence")
	}
	evidence, err := authenticate(ctx, s.headerDigest, page.Sequence, limits)
	if err != nil {
		return errors.Wrap(err, "authenticate v4 source page")
	}
	if evidence.Digest != digest {
		return errors.Wrap(errV4Stream, "authenticated v4 source page digest mismatch")
	}
	events := page.OrderedEvents.Events
	if len(events) > limits.Rows || len(events) > limits.ScanRows || len(evidence.Skipped) > limits.ScanRows-len(events) {
		return ErrInvalidExportBudget
	}
	if page.Terminal && (len(events) == limits.Rows || len(events)+len(evidence.Skipped) == limits.ScanRows) {
		return errV4Stream
	}
	return s.verifyScanPositions(page, evidence, limits)
}

// Merge the two ordered lists without allocating another list. Each charged
// position advances from the prior cursor and obeys the same floor rule as
// the source walker. The final charged position must match a nonterminal
// page's resume cursor.
func (s *v4Staging) validateSkipped(evidence MigrationV4PageEvidence) error {
	skipped, kinds := evidence.Skipped, evidence.SkippedKinds
	if kinds != nil && len(kinds) != len(skipped) {
		return errV4Stream
	}
	for i, cursor := range skipped {
		kind := MigrationV4SkipUnspecified
		if kinds != nil {
			kind = kinds[i]
		}
		if !s.validSkippedPosition(cursor, kind) {
			return errV4Stream
		}
	}
	return nil
}

func (s *v4Staging) verifyScanPositions(page *v4.Page, evidence MigrationV4PageEvidence, limits MigrationV4PageLimits) error {
	skipped := evidence.Skipped
	events := page.OrderedEvents.Events
	// decodeIncomingPage checks the actual wire bytes, including the cursor
	// only when present. Charge all examined positions against scan limits.
	if len(skipped) > limits.ScanRows-len(events) {
		return ErrInvalidExportBudget
	}
	if err := s.validateSkipped(evidence); err != nil {
		return err
	}
	remaining := limits.KeyBytes
	cursor := page.PriorCursor
	for len(events) > 0 || len(skipped) > 0 {
		var next *v4.Cursor
		if v4EventPrecedesSkipped(events, skipped) {
			next = &v4.Cursor{RawKey: events[0].RawKey, OriginalTS: events[0].OriginalTS}
			events = events[1:]
		} else {
			next = skipped[0]
			skipped = skipped[1:]
		}
		if !s.advancesScan(cursor, next) {
			return errV4Stream
		}
		if len(next.RawKey) > remaining {
			return ErrInvalidExportBudget
		}
		remaining -= len(next.RawKey)
		cursor = next
	}
	if !page.Terminal && !cursor.Equal(page.NextCursor) {
		return errV4Stream
	}
	return nil
}

func v4EventPrecedesSkipped(events []*v4.Event, skipped []*v4.Cursor) bool {
	return len(skipped) == 0 || len(events) > 0 && v4PositionBefore(events[0].RawKey, events[0].OriginalTS, skipped[0].Key(), skipped[0].Timestamp())
}

func (s *v4Staging) validSkippedPosition(cursor *v4.Cursor, kind MigrationV4SkippedKind) bool {
	if cursor == nil || !s.containsCursor(cursor) {
		return false
	}
	base, delta, err := s.selectedRoutes(cursor.RawKey, cursor.OriginalTS)
	if err != nil {
		return false
	}
	switch kind {
	case MigrationV4SkipUnspecified, MigrationV4SkipTombstone:
		return !base && !delta
	case MigrationV4SkipBaseValue:
		return !base
	case MigrationV4SkipDeltaValue:
		return !delta
	default:
		return false
	}
}

func (s *v4Staging) advancesScan(cursor, next *v4.Cursor) bool {
	if cursor == nil {
		return true
	}
	key, ts := cursor.RawKey, cursor.OriginalTS
	return v4PositionBefore(key, ts, next.RawKey, next.OriginalTS) && (!bytes.Equal(key, next.RawKey) || ts > s.floor)
}

func v4PositionBefore(key []byte, ts uint64, nextKey []byte, nextTS uint64) bool {
	cmp := bytes.Compare(key, nextKey)
	return cmp < 0 || cmp == 0 && ts > nextTS
}
