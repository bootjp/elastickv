package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// v4ManifestSource reads only the nonempty directory slots of a previously
// sealed bracket. The validated old header selects the old route, while p
// selects the new (possibly narrower) child interval.
type v4ManifestSource struct{ *v4PrivateView }

func (v v4ManifestSource) manifestSlot(slot uint64) (*pb.MigrationV4Page, error) {
	seq, err := v.directoryPage(v.ctx, v.st, slot)
	if err != nil {
		return nil, err
	}
	page, err := v.readProjectedPage(v.ctx, v.st, seq)
	if err != nil {
		return nil, err
	}
	if len(page.OrderedEvents.Events) == 0 {
		return nil, errV4Stream
	}
	return page, nil
}

func (v v4ManifestSource) seekManifestSlot(key []byte, ts uint64) (uint64, error) {
	lo, hi := uint64(1), v.pages
	for lo < hi {
		mid := lo + ((hi - lo) >> 1)
		page, err := v.manifestSlot(mid)
		if err != nil {
			return 0, err
		}
		events := page.OrderedEvents.Events
		last := events[len(events)-1]
		if v4PositionBefore(last.RawKey, last.OriginalTs, key, ts) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (v v4ManifestSource) walkV4Projection(ctx context.Context, p *v4AliasProjection, start, cursor []byte, visit v4ProjectionVisit) (bool, error) {
	if scope := v4IndexedScope(ctx, v.st); scope == nil || scope != v4IndexedScope(v.ctx, v.st) {
		return false, ErrRaftControlScopeRequired
	}
	if !v.coversProjection(p) {
		return false, ErrMigrationOwnership
	}
	pos, err := decodeMVCCHistoryCursor(cursor)
	if err != nil {
		return false, err
	}
	ts := ^uint64(0)
	if pos.hasKey {
		start, ts = pos.key, pos.commitTS
	}
	return v.visitManifestPages(ctx, start, ts, pos.hasKey, p.end, visit)
}

func (v v4ManifestSource) visitManifestPages(ctx context.Context, start []byte, ts uint64, hasCursor bool, end []byte, visit v4ProjectionVisit) (bool, error) {
	slot, err := v.seekManifestSlot(start, ts)
	if err != nil {
		return false, err
	}
	var skip []byte
	for slot <= v.pages {
		if err := ctx.Err(); err != nil {
			return false, errors.Wrap(err, "read sealed manifest bracket")
		}
		page, err := v.manifestSlot(slot)
		if err != nil {
			return false, err
		}
		lastKey := page.OrderedEvents.Events[len(page.OrderedEvents.Events)-1].RawKey
		reachedEnd := trimManifestPage(page, end)
		stop, err := visitV4ViewPage(page, start, ts, hasCursor, &skip, visit)
		if err != nil || stop {
			return false, err
		}
		if reachedEnd || slot == v.pages {
			return true, nil
		}
		slot, err = v.nextManifestSlot(slot, lastKey, skip)
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

func trimManifestPage(page *pb.MigrationV4Page, end []byte) bool {
	events := page.OrderedEvents.Events
	n := len(events)
	for n > 0 && pastScanEnd(events[n-1].RawKey, end) {
		n--
	}
	page.OrderedEvents.Events = events[:n]
	return n < len(events)
}

func (v v4ManifestSource) nextManifestSlot(slot uint64, lastKey, skip []byte) (uint64, error) {
	if !bytes.Equal(skip, lastKey) {
		return slot + 1, nil
	}
	after, err := v.seekManifestSlot(append(bytes.Clone(skip), 0), ^uint64(0))
	return max(slot+1, after), err
}

// Manifest-selected brackets use the same private records, directory, ACK,
// admission budget and seal format as the original alias stream. Every read
// of a durable page rechecks the selector derived by the local participant.
func decodeV4ProjectedPage(raw []byte) (*pb.MigrationV4Page, error) {
	page := new(pb.MigrationV4Page)
	if err := pb.UnmarshalMigrationV4(raw, page); err != nil {
		return nil, errors.Wrap(err, "decode v4 manifest page")
	}
	return page, nil
}

func (s *v4Staging) readProjectedPage(ctx context.Context, st RaftControlMetadataStore, seq uint64) (*pb.MigrationV4Page, error) {
	record, err := readV4Metadata(ctx, st, s.key('p', seq))
	if err != nil {
		return nil, err
	}
	if len(record) < sha256.Size {
		return nil, errV4Stream
	}
	raw := record[sha256.Size:]
	digest := sha256.Sum256(raw)
	if !bytes.Equal(digest[:], record[:sha256.Size]) {
		return nil, errV4Stream
	}
	page, err := decodeV4ProjectedPage(raw)
	if err != nil {
		return nil, err
	}
	if page.Sequence != seq {
		return nil, errV4Stream
	}
	return page, s.validateProjectedPage(page)
}

func (t *MigrationV4Transfer) stageProjectedPage(raw []byte, digest [sha256.Size]byte) (*pb.MigrationV4PageAck, error) {
	s := t.job
	if len(raw) > maxSnapshotValueSize-sha256.Size {
		return nil, ErrValueTooLarge
	}
	// Resolve the durable profile, or authenticate the profile for page one
	// of a new stream, before hashing or decoding the untrusted page.
	limits, first, err := s.admissionProfile(t.ctx, t.st, 1, t.authority.PageProfile)
	if err != nil {
		return nil, err
	}
	page, err := s.decodeIncomingPage(raw, digest, limits)
	if err != nil {
		return nil, err
	}
	ack := &pb.MigrationV4PageAck{HeaderDigest: page.HeaderDigest, Sequence: page.Sequence, PageDigest: digest[:]}
	count, replay, err := t.resumeProjectedPage(page, raw, digest, first)
	if err != nil {
		return nil, err
	}
	if replay {
		return ack, nil
	}
	if err := t.verifyProjectedEvidence(page, digest, limits); err != nil {
		return nil, err
	}
	if err := s.appendPage(t.ctx, t.st, page, raw, digest, count, first, limits); err != nil {
		return nil, err
	}
	return ack, nil
}

func (s *v4Staging) decodeIncomingPage(raw []byte, digest [sha256.Size]byte, limits MigrationV4PageLimits) (*pb.MigrationV4Page, error) {
	if len(raw) > limits.Bytes {
		return nil, ErrInvalidExportBudget
	}
	if sha256.Sum256(raw) != digest {
		return nil, errV4Stream
	}
	page, err := decodeV4ProjectedPage(raw)
	if err != nil {
		return nil, err
	}
	if err := limits.checkEventBudget(page); err != nil {
		return nil, err
	}
	return page, s.validateProjectedPage(page)
}

func (t *MigrationV4Transfer) resumeProjectedPage(page *pb.MigrationV4Page, raw []byte, digest [sha256.Size]byte, first bool) (uint64, bool, error) {
	if first {
		if page.Sequence != 1 {
			return 0, false, errV4Stream
		}
		return 0, false, nil
	}
	s := t.job
	last, count, err := s.progress(t.ctx, t.st)
	if err != nil {
		return 0, false, err
	}
	if page.Sequence <= last {
		return count, true, s.replayPage(t.ctx, t.st, page, raw, digest, last, count)
	}
	if page.Sequence-1 != last {
		return 0, false, errV4Stream
	}
	prev, err := s.readProjectedPage(t.ctx, t.st, last)
	if err != nil {
		return 0, false, err
	}
	if prev.Terminal || !proto.Equal(prev.NextCursor, page.PriorCursor) {
		return 0, false, errV4Stream
	}
	return count, false, nil
}

func (t *MigrationV4Transfer) verifyProjectedEvidence(page *pb.MigrationV4Page, digest [sha256.Size]byte, limits MigrationV4PageLimits) error {
	if t.authority.SourcePageEvidence == nil {
		return ErrMigrationOwnership
	}
	s := t.job
	evidence, err := t.authority.SourcePageEvidence(t.ctx, s.headerDigest, page.Sequence, limits)
	if err != nil {
		return errors.Wrap(err, "authenticate manifest page")
	}
	if evidence.Digest != digest || len(evidence.Skipped) != 0 {
		return errV4Stream
	}
	return s.verifyScanPositions(page, nil, limits)
}

func (l MigrationV4PageLimits) checkEventBudget(page *pb.MigrationV4Page) error {
	emitted := len(page.OrderedEvents.Events)
	limit := min(l.Rows, l.ScanRows)
	if emitted > limit {
		return ErrInvalidExportBudget
	}
	if len(page.PriorCursor.GetRawKey()) > l.KeyBytes || len(page.NextCursor.GetRawKey()) > l.KeyBytes {
		return ErrInvalidExportBudget
	}
	remaining := l.KeyBytes
	for _, event := range page.OrderedEvents.Events {
		if len(event.RawKey) > remaining {
			return ErrInvalidExportBudget
		}
		remaining -= len(event.RawKey)
	}
	if page.Terminal && emitted == limit {
		return errV4Stream
	}
	return nil
}

func (t *MigrationV4Transfer) stageProjectedSeal(raw []byte) error {
	if err := validateValueSize(raw); err != nil {
		return err
	}
	var expected pb.MigrationV4Seal
	if err := pb.UnmarshalMigrationV4(raw, &expected); err != nil {
		return errors.Wrap(err, "decode manifest seal")
	}
	if err := t.verifyProjectedSeal(&expected); err != nil {
		return err
	}
	return t.persistProjectedSeal(raw)
}

func (t *MigrationV4Transfer) verifyProjectedSeal(expected *pb.MigrationV4Seal) error {
	s := t.job
	last, count, err := s.progress(t.ctx, t.st)
	if err != nil {
		return err
	}
	header, err := readV4Metadata(t.ctx, t.st, s.key('h', 0))
	if err != nil {
		return err
	}
	if !s.matchesHeader(header) || last != expected.TerminalSequence {
		return errV4Stream
	}
	if _, err := s.readProfile(t.ctx, t.st); err != nil {
		return err
	}
	return t.checkProjectedChain(expected, last, count)
}

func (t *MigrationV4Transfer) checkProjectedChain(expected *pb.MigrationV4Seal, last, count uint64) error {
	s := t.job
	var slot uint64
	actual, err := computeV4Seal(s.v4AliasProjection, func(seq uint64, _ *pb.MigrationV4Cursor) (*pb.MigrationV4Page, error) {
		if seq > last {
			return nil, errV4Stream
		}
		page, err := s.readProjectedPage(t.ctx, t.st, seq)
		if err != nil || len(page.OrderedEvents.Events) == 0 {
			return page, err
		}
		slot++
		indexed, err := s.directoryPage(t.ctx, t.st, slot)
		if err != nil {
			return nil, err
		}
		if indexed != seq {
			return nil, errV4Stream
		}
		return page, nil
	})
	if err != nil {
		return err
	}
	if slot != count || !proto.Equal(actual, expected) {
		return errV4Stream
	}
	return nil
}

func (t *MigrationV4Transfer) persistProjectedSeal(raw []byte) error {
	s := t.job
	key := s.key('s', 0)
	prev, err := readV4Metadata(t.ctx, t.st, key)
	if err == nil {
		if !bytes.Equal(prev, raw) {
			return errV4Stream
		}
		return stageV4Metadata(t.ctx, t.st, key, raw)
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	budget, err := v4AdmissionBudget(t.ctx, t.st, true)
	if err != nil {
		return err
	}
	budget.add(len(key), len(raw))
	if err := budget.stage(t.ctx, t.st); err != nil {
		return err
	}
	return stageV4Metadata(t.ctx, t.st, key, raw)
}
