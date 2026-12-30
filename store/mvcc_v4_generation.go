package store

import (
	"bytes"
	"crypto/sha256"
	"sort"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// MigrationGeneration is an immutable bracket of an export. The applied
// ownership decision, not a seal or a catalog watcher, selects which one
// may serve. The view cannot escape its indexed entry.
type MigrationGeneration struct {
	transfer MigrationV4Transfer
	pages    uint64
}

// OpenGeneration verifies the complete stored chain before it can be used
// for promotion. A different job with identical values is not interchangeable.
func (t MigrationV4Transfer) OpenGeneration(header, expected [sha256.Size]byte) (*MigrationGeneration, error) {
	g, seal, err := t.loadGeneration(header, expected)
	if err != nil {
		return nil, err
	}
	if err := t.verifyProjectedSeal(seal); err != nil {
		return nil, generationReadError(err)
	}
	return g, nil
}

// loadGeneration checks the current seal and progress even when the
// caller has already verified the chain and its materialized rows.
func (t MigrationV4Transfer) loadGeneration(header, expected [sha256.Size]byte) (*MigrationGeneration, *v4.Seal, error) {
	if !v4IndexedScope(t.ctx, t.st).active() {
		return nil, nil, ErrRaftControlScopeRequired
	}
	if t.job.headerDigest != header {
		return nil, nil, ErrMigrationOwnership
	}
	raw, err := readV4Metadata(t.ctx, t.st, t.job.key('s', 0))
	if err != nil {
		return nil, nil, generationReadError(err)
	}
	if sha256.Sum256(raw) != expected {
		return nil, nil, ErrMigrationOwnership
	}
	var seal v4.Seal
	if err := t.job.codec.DecodeSeal(raw, &seal); err != nil {
		return nil, nil, errors.Wrap(err, "decode generation seal")
	}
	last, count, err := t.job.progress(t.ctx, t.st)
	if err != nil {
		return nil, nil, generationReadError(err)
	}
	if last != seal.TerminalSequence {
		return nil, nil, errV4Stream
	}
	return &MigrationGeneration{transfer: t, pages: count}, &seal, nil
}

// Missing generation metadata is not a negative user-key lookup.
func generationReadError(err error) error {
	if errors.Is(err, ErrReadBudgetExceeded) {
		return ErrReadBudgetExceeded
	}
	if errors.Is(err, ErrKeyNotFound) {
		return errV4Stream
	}
	return errors.Join(errV4Stream, err)
}

func (g *MigrationGeneration) events(slot uint64) ([]*v4.Event, error) {
	t := g.transfer
	if !v4IndexedScope(t.ctx, t.st).active() {
		return nil, ErrRaftControlScopeRequired
	}
	seq, err := t.job.directoryPage(t.ctx, t.st, slot)
	if err != nil {
		return nil, generationReadError(err)
	}
	page, err := t.job.readProjectedPage(t.ctx, t.st, seq)
	if err != nil {
		return nil, generationReadError(err)
	}
	if len(page.OrderedEvents.Events) == 0 {
		return nil, errV4Stream
	}
	return page.OrderedEvents.Events, nil
}

// EventAt returns the newest retained event at or below ts. A nil event is
// authoritative absence in this generation. Neither nil nor Absent permits
// falling back to another generation. Keep Delete distinct for OCC.
func (g *MigrationGeneration) EventAt(key []byte, ts uint64) (*v4.Event, error) {
	t := g.transfer
	if !v4IndexedScope(t.ctx, t.st).active() {
		return nil, ErrRaftControlScopeRequired
	}
	if ts < t.job.floor {
		return nil, ErrReadTSCompacted
	}
	base, delta, err := t.job.selectedRoutes(key, min(ts, t.job.cut))
	if err != nil {
		return nil, err
	}
	if !base && !delta {
		return nil, ErrMigrationOwnership
	}
	return g.seek(key, ts)
}

// The directory skips scan-only pages. A key may span multiple event pages,
// so the lower bound includes both the raw key and descending timestamp.
func (g *MigrationGeneration) seek(key []byte, ts uint64) (*v4.Event, error) {
	atOrAfter := func(e *v4.Event) bool {
		c := bytes.Compare(e.RawKey, key)
		return c > 0 || c == 0 && e.OriginalTS <= ts
	}
	var match *v4.Event
	for low, high := uint64(0), g.pages; low < high; {
		mid := low + (high-low)>>1
		events, err := g.events(mid + 1)
		if err != nil {
			return nil, err
		}
		n := sort.Search(len(events), func(i int) bool { return atOrAfter(events[i]) })
		if n == len(events) {
			low = mid + 1
			continue
		}
		match = events[n]
		high = mid
	}
	if match == nil || !bytes.Equal(key, match.RawKey) {
		return nil, nil
	}
	return match, nil
}

// VisibleAt reads only this generation. A live write made after the ownership
// fence must be resolved by the caller before reading the sealed base.
func (g *MigrationGeneration) VisibleAt(key []byte, ts uint64) (VersionedValue, error) {
	e, err := g.EventAt(key, ts)
	if err != nil {
		return VersionedValue{}, err
	}
	if e == nil || e.Kind != v4.Value || (e.ExpireAt != 0 && e.ExpireAt <= ts) {
		return VersionedValue{}, ErrKeyNotFound
	}
	return VersionedValue{TS: e.OriginalTS, Value: bytes.Clone(e.Payload), ExpireAt: e.ExpireAt}, nil
}
