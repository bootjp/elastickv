package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// MigrationV4PageEvidence contains the canonical page digest and the ordered
// positions charged by the source that did not emit events. This includes
// skipped positions on terminal pages, which have no wire cursor.
type MigrationV4PageEvidence struct {
	Digest  [sha256.Size]byte
	Skipped []*pb.MigrationV4Cursor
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

func (s *v4Staging) verifyPageEvidence(ctx context.Context, page *pb.MigrationV4Page, digest [sha256.Size]byte, limits MigrationV4PageLimits, authenticate v4SourcePageEvidence) error {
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
func (s *v4Staging) verifyScanPositions(page *pb.MigrationV4Page, skipped []*pb.MigrationV4Cursor, limits MigrationV4PageLimits) error {
	events := page.OrderedEvents.Events
	envelope := &pb.MigrationV4Page{
		Sequence: page.Sequence, PriorCursor: page.PriorCursor, HeaderDigest: page.HeaderDigest,
		EventDigest: page.EventDigest, OrderedEvents: &pb.MigrationV4Events{},
	}
	budget := v4PageBuilder{limits: limits, envelope: proto.Size(envelope)}
	cursor := page.PriorCursor
	for len(events) > 0 || len(skipped) > 0 {
		var next *pb.MigrationV4Cursor
		added := 0
		if v4EventPrecedesSkipped(events, skipped) {
			next = &pb.MigrationV4Cursor{RawKey: events[0].RawKey, OriginalTs: events[0].OriginalTs}
			added = proto.Size(&pb.MigrationV4Events{Events: events[:1]})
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
	if next := page.NextCursor; next != nil && (!bytes.Equal(cursor.GetRawKey(), next.RawKey) || cursor.GetOriginalTs() != next.OriginalTs) {
		return errV4Stream
	}
	return nil
}

func v4EventPrecedesSkipped(events []*pb.MigrationV4Event, skipped []*pb.MigrationV4Cursor) bool {
	return len(skipped) == 0 || len(events) > 0 && v4PositionBefore(events[0].RawKey, events[0].OriginalTs, skipped[0].GetRawKey(), skipped[0].GetOriginalTs())
}

func (s *v4Staging) validSkippedPosition(cursor *pb.MigrationV4Cursor) bool {
	if cursor == nil || len(cursor.ProtoReflect().GetUnknown()) != 0 || !s.validCursor(cursor) || cursor.OriginalTs == 0 {
		return false
	}
	base, delta := s.aliases(cursor.RawKey, cursor.OriginalTs)
	return !base && !delta
}

func (s *v4Staging) chargeScanPosition(budget *v4PageBuilder, cursor, next *pb.MigrationV4Cursor, added int) error {
	key, ts := cursor.GetRawKey(), cursor.GetOriginalTs()
	if !v4PositionBefore(key, ts, next.RawKey, next.OriginalTs) || bytes.Equal(key, next.RawKey) && ts <= s.floor {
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
