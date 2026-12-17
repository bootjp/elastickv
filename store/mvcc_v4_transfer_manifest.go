package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// v4ManifestSource reads only the nonempty directory slots of a previously
// sealed bracket. The validated old header selects the old route, while p
// selects the new (possibly narrower) child interval.
type v4ManifestSource struct{ *v4PrivateView }

func (v v4ManifestSource) manifestSlot(slot uint64) (*v4.Page, error) {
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
		if v4PositionBefore(last.RawKey, last.OriginalTS, key, ts) {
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

func trimManifestPage(page *v4.Page, end []byte) bool {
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
func (s *v4Staging) decodeV4ProjectedPage(raw []byte) (*v4.Page, error) {
	page := new(v4.Page)
	if err := s.codec.DecodePage(raw, page); err != nil {
		return nil, errors.Wrap(err, "decode v4 manifest page")
	}
	return page, nil
}

func (s *v4Staging) readProjectedPage(ctx context.Context, st RaftControlMetadataStore, seq uint64) (*v4.Page, error) {
	record, err := s.readBulk(ctx, st, s.key('p', seq))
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
	page, err := s.decodeV4ProjectedPage(raw)
	if err != nil {
		return nil, err
	}
	if page.Sequence != seq {
		return nil, errV4Stream
	}
	return page, s.validateProjectedPage(page)
}

func (t *MigrationV4Transfer) stageProjectedPage(raw []byte, digest [sha256.Size]byte) (*v4.PageAck, error) {
	s := t.job
	if len(raw) > maxSnapshotValueSize-sha256.Size {
		return nil, ErrValueTooLarge
	}
	// Never infer an opening from the first page. The prior Raft entry
	// fixes the authenticated header and its resource limits.
	openingCtx := context.WithValue(t.ctx, preEntryControlRead{}, true)
	header, err := readV4Metadata(openingCtx, t.st, s.key('h', 0))
	if err != nil {
		return nil, err
	}
	if !s.matchesHeader(header) {
		return nil, errV4Stream
	}
	limits, err := s.readProfile(openingCtx, t.st)
	if err != nil {
		return nil, err
	}
	page, err := s.decodeIncomingPage(raw, digest, limits)
	if err != nil {
		return nil, err
	}
	ack := &v4.PageAck{HeaderDigest: page.HeaderDigest, Sequence: page.Sequence, PageDigest: digest[:]}
	count, replay, err := t.resumeProjectedPage(page, raw, digest)
	if err != nil {
		return nil, err
	}
	if replay {
		return ack, nil
	}
	if err := t.verifyProjectedEvidence(page, digest, limits); err != nil {
		return nil, err
	}
	if err := s.appendPage(t.ctx, t.st, page, raw, digest, count, false, limits); err != nil {
		return nil, err
	}
	return ack, nil
}

func (s *v4Staging) decodeIncomingPage(raw []byte, digest [sha256.Size]byte, limits MigrationV4PageLimits) (*v4.Page, error) {
	if len(raw) > limits.Bytes {
		return nil, ErrInvalidExportBudget
	}
	if sha256.Sum256(raw) != digest {
		return nil, errV4Stream
	}
	page, err := s.decodeV4ProjectedPage(raw)
	if err != nil {
		return nil, err
	}
	if err := limits.checkEventBudget(page); err != nil {
		return nil, err
	}
	return page, s.validateProjectedPage(page)
}

func (t *MigrationV4Transfer) resumeProjectedPage(page *v4.Page, raw []byte, digest [sha256.Size]byte) (uint64, bool, error) {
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
	if last == 0 {
		return 0, false, nil
	}
	prev, err := s.readProjectedPage(t.ctx, t.st, last)
	if err != nil {
		return 0, false, err
	}
	if prev.Terminal || !prev.NextCursor.Equal(page.PriorCursor) {
		return 0, false, errV4Stream
	}
	return count, false, nil
}

func (t *MigrationV4Transfer) verifyProjectedEvidence(page *v4.Page, digest [sha256.Size]byte, limits MigrationV4PageLimits) error {
	if t.authority.SourcePageEvidence == nil {
		return ErrMigrationOwnership
	}
	s := t.job
	evidence, err := t.authority.SourcePageEvidence(t.ctx, s.headerDigest, page.Sequence, limits)
	if err != nil {
		return errors.Wrap(err, "authenticate manifest page")
	}
	if evidence.Digest != digest {
		return errV4Stream
	}
	return s.verifyScanPositions(page, evidence, limits)
}

func (l MigrationV4PageLimits) checkEventBudget(page *v4.Page) error {
	emitted := len(page.OrderedEvents.Events)
	limit := min(l.Rows, l.ScanRows)
	if emitted > limit {
		return ErrInvalidExportBudget
	}
	if len(page.PriorCursor.Key()) > l.KeyBytes || len(page.NextCursor.Key()) > l.KeyBytes {
		return ErrInvalidExportBudget
	}
	remaining := l.KeyBytes
	for _, event := range page.OrderedEvents.Events {
		if len(event.RawKey) > remaining {
			return ErrInvalidExportBudget
		}
		remaining -= len(event.RawKey)
	}
	return nil
}

func (t *MigrationV4Transfer) stageProjectedSeal(raw []byte) error {
	if err := validateValueSize(raw); err != nil {
		return err
	}
	var expected v4.Seal
	if err := t.job.codec.DecodeSeal(raw, &expected); err != nil {
		return errors.Wrap(err, "decode manifest seal")
	}
	if err := t.verifyProjectedSeal(&expected); err != nil {
		return err
	}
	return t.persistProjectedSeal(raw)
}

func (t *MigrationV4Transfer) verifyProjectedSeal(expected *v4.Seal) error {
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

func (t *MigrationV4Transfer) checkProjectedChain(expected *v4.Seal, last, count uint64) error {
	s := t.job
	var slot uint64
	actual, err := computeV4Seal(s.v4AliasProjection, func(seq uint64, _ *v4.Cursor) (*v4.Page, error) {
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
	if slot != count || !actual.Equal(expected) {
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
	credit := max(0, v4SealReservationBytes(len(s.end))-len(raw))
	budget, err := v4AdmissionBudgetWithCredit(t.ctx, t.st, true, int64(credit))
	if err != nil {
		return err
	}
	if err := t.consumeSealReservation(&budget, len(raw)); err != nil {
		return err
	}
	return stageV4Metadata(t.ctx, t.st, key, raw)
}
