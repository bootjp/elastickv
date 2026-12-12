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
}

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
	if len(raw) != v4ProfileBytes || !bytes.Equal(raw[:sha256.Size], s.headerDigest[:]) {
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
	return s.verifyScanPositions(page, evidence.Skipped, limits)
}

// Merge the two ordered lists without allocating another list. Each charged
// position advances from the prior cursor and obeys the same floor rule as
// the source walker. The final charged position must match a nonterminal
// page's resume cursor.
func (s *v4Staging) verifyScanPositions(page *v4.Page, skipped []*v4.Cursor, limits MigrationV4PageLimits) error {
	events := page.OrderedEvents.Events
	envelope := &v4.Page{
		Sequence: page.Sequence, PriorCursor: page.PriorCursor, HeaderDigest: page.HeaderDigest,
		EventDigest: page.EventDigest, OrderedEvents: &v4.Events{},
	}
	budget := v4PageBuilder{projection: s.v4AliasProjection, limits: limits, envelope: s.codec.PageSize(envelope)}
	cursor := page.PriorCursor
	for len(events) > 0 || len(skipped) > 0 {
		var next *v4.Cursor
		added := 0
		if v4EventPrecedesSkipped(events, skipped) {
			next = &v4.Cursor{RawKey: events[0].RawKey, OriginalTS: events[0].OriginalTS}
			added = s.codec.EventSize(events[0])
			events = events[1:]
		} else {
			next = skipped[0]
			if !s.validSkippedPosition(next) {
				return errV4Stream
			}
			skipped = skipped[1:]
		}
		if err := s.chargeScanPosition(&budget, cursor, next, added); err != nil {
			return err
		}
		cursor = next
	}
	if next := page.NextCursor; next != nil && (!bytes.Equal(cursor.Key(), next.RawKey) || cursor.Timestamp() != next.OriginalTS) {
		return errV4Stream
	}
	return nil
}

func v4EventPrecedesSkipped(events []*v4.Event, skipped []*v4.Cursor) bool {
	return len(skipped) == 0 || len(events) > 0 && v4PositionBefore(events[0].RawKey, events[0].OriginalTS, skipped[0].Key(), skipped[0].Timestamp())
}

func (s *v4Staging) validSkippedPosition(cursor *v4.Cursor) bool {
	if cursor == nil || !s.validCursor(cursor) || cursor.OriginalTS == 0 {
		return false
	}
	base, delta := s.aliases(cursor.RawKey, cursor.OriginalTS)
	return !base && !delta
}

func (s *v4Staging) chargeScanPosition(budget *v4PageBuilder, cursor, next *v4.Cursor, added int) error {
	key, ts := cursor.Key(), cursor.Timestamp()
	if !v4PositionBefore(key, ts, next.RawKey, next.OriginalTS) || bytes.Equal(key, next.RawKey) && ts <= s.floor {
		return errV4Stream
	}
	if !budget.fits(added, next) {
		return ErrInvalidExportBudget
	}
	budget.keyBytes += len(next.RawKey)
	budget.eventsBytes += added
	return nil
}

func v4PositionBefore(key []byte, ts uint64, nextKey []byte, nextTS uint64) bool {
	cmp := bytes.Compare(key, nextKey)
	return cmp < 0 || cmp == 0 && ts > nextTS
}
