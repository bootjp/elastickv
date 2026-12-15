package store

import (
	"bytes"
	"crypto/sha256"

	"github.com/bootjp/elastickv/internal/s3keys"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const (
	v4Value  = v4.Value
	v4Delete = v4.Delete
	v4Absent = v4.Absent
)

// MigrationV4BracketProjection binds a participant's locally derived catalog
// selector to its exact header. The alias uses value-dependent routing in the
// store. All other export brackets require SelectKey on both participants.
type MigrationV4BracketProjection struct {
	Header    *v4.JobHeader
	SelectKey func([]byte) (bool, error)
}

const v4LegacyAliasBracket = 43 // distribution.MigrationFamilyLegacyListMetaDelta

// v4AliasProjection also carries the planner selector for ordinary brackets.
type v4AliasProjection struct {
	codec                            v4.Codec
	start, end, routeStart, routeEnd []byte
	floor, cut                       uint64
	headerDigest                     [sha256.Size]byte
	selectKey                        func([]byte) (bool, error)
}

func newV4Projection(codec v4.Codec, h *v4.JobHeader, local *MigrationV4BracketProjection) (*v4AliasProjection, error) {
	if !validV4ProjectionScope(h) {
		return nil, ErrMigrationOwnership
	}
	if local != nil && !codec.EqualJobHeaders(local.Header, h) {
		return nil, ErrMigrationOwnership
	}
	selectKey, err := local.selector(h)
	if err != nil {
		return nil, err
	}
	wire, err := codec.EncodeJobHeader(h)
	if err != nil {
		return nil, errors.Wrap(err, "marshal projection header")
	}
	return &v4AliasProjection{codec: codec, start: bytes.Clone(h.PhysicalStart), end: bytes.Clone(h.PhysicalEnd), selectKey: selectKey,
		routeStart: bytes.Clone(h.RouteStart), routeEnd: bytes.Clone(h.RouteEnd),
		floor: h.HistoryFloor, cut: h.FencedCut, headerDigest: sha256.Sum256(wire)}, nil
}

func validV4ProjectionScope(h *v4.JobHeader) bool {
	return h != nil && len(h.DescriptorDigest) == sha256.Size && h.HistoryFloor > 0 && h.HistoryFloor <= h.FencedCut &&
		(len(h.RouteEnd) == 0 || bytes.Compare(h.RouteStart, h.RouteEnd) < 0)
}

func (local *MigrationV4BracketProjection) selector(h *v4.JobHeader) (func([]byte) (bool, error), error) {
	if h.BracketID == v4LegacyAliasBracket {
		start := []byte(LegacyListMetaDeltaPrefix)
		if !bytes.Equal(h.PhysicalStart, start) || !bytes.Equal(h.PhysicalEnd, PrefixScanEnd(start)) || local != nil && local.SelectKey != nil {
			return nil, ErrMigrationOwnership
		}
		return nil, nil
	}
	if local == nil || local.SelectKey == nil {
		return nil, ErrMigrationOwnership
	}
	return local.SelectKey, nil
}

func (p *v4AliasProjection) owns(key []byte) bool {
	return key != nil && bytes.Compare(key, p.routeStart) >= 0 && (len(p.routeEnd) == 0 || bytes.Compare(key, p.routeEnd) < 0)
}

func (p *v4AliasProjection) aliases(key []byte, ts uint64) (baseOwned, deltaOwned bool) {
	delta := ExtractLegacyListUserKeyFromDelta(key)
	if delta == nil || ts > p.cut {
		return false, false
	}
	return p.owns(ExtractListUserKey(key)), p.owns(delta)
}

func (p *v4AliasProjection) selectedRoutes(key []byte, ts uint64) (base, delta bool, err error) {
	if ts > p.cut || !p.containsPosition(key) {
		return false, false, nil
	}
	if p.selectKey == nil {
		base, delta = p.aliases(key, ts)
		return base, delta, nil
	}
	owned, err := p.selectKey(key)
	// Ordinary rows have the same owner for every payload.
	return owned, owned, err
}

func (p *v4AliasProjection) acceptsEvent(e *v4.Event) bool {
	base, delta, err := p.selectedRoutes(e.RawKey, e.OriginalTS)
	if err != nil {
		return false
	}
	if e.Kind != v4Value {
		return base || delta
	}
	if IsListMetaDeltaValue(e.Payload) {
		return delta
	}
	return base
}

func (p *v4AliasProjection) containsPosition(key []byte) bool {
	return bytes.Compare(key, p.start) >= 0 && !pastScanEnd(key, p.end) && !bytes.HasPrefix(key, []byte(s3keys.ChunkBlobPrefix))
}

// The canonical decoder has already checked ordering, event payloads, and
// cursor presence. Both new pages and durable pages must agree with this
// participant's physical interval, route ownership and retained anchor.
func (p *v4AliasProjection) validateProjectedPage(page *v4.Page) error {
	if !bytes.Equal(page.HeaderDigest, p.headerDigest[:]) {
		return errV4Stream
	}
	if !p.containsCursor(page.PriorCursor) || !p.containsCursor(page.NextCursor) {
		return errV4Stream
	}
	return p.validateProjectedEvents(page)
}

func (p *v4AliasProjection) containsCursor(c *v4.Cursor) bool {
	if c == nil {
		return true
	}
	base, delta, err := p.selectedRoutes(c.RawKey, c.OriginalTS)
	return err == nil && (base || delta)
}

func (p *v4AliasProjection) validateProjectedEvents(page *v4.Page) error {
	key, ts := page.PriorCursor.Key(), page.PriorCursor.Timestamp()
	for _, e := range page.OrderedEvents.Events {
		if !p.acceptsEvent(e) || bytes.Equal(e.RawKey, key) && ts <= p.floor {
			return errV4Stream
		}
		key, ts = e.RawKey, e.OriginalTS
	}
	if c := page.NextCursor; c != nil && (len(page.OrderedEvents.Events) == 0 || !bytes.Equal(c.RawKey, key) || c.OriginalTS != ts) {
		return errV4Stream
	}
	return nil
}

// MigrationV4PageLimits bounds one transfer page. ScanRows and KeyBytes bound
// the local scan, including discarded positions. Only emitted events can divide
// the authenticated stream into pages. Bytes limits the complete encoded page.
type MigrationV4PageLimits struct{ ScanRows, Rows, KeyBytes, Bytes int }

type v4ProjectionLimits = MigrationV4PageLimits

func (l MigrationV4PageLimits) valid() bool {
	return l.ScanRows > 0 && l.Rows > 0 && l.KeyBytes > 0 && l.Bytes > 0
}

type v4PageBuilder struct {
	projection                      *v4AliasProjection
	limits                          v4ProjectionLimits
	envelope, keyBytes, eventsBytes int
}

func (b *v4PageBuilder) fits(added int, next *v4.Cursor) bool {
	if added < 0 || added > b.limits.Bytes-b.eventsBytes || len(next.RawKey) > b.limits.KeyBytes-b.keyBytes {
		return false
	}
	size := b.eventsBytes + added
	if size < 0 {
		return false
	}
	remaining := b.limits.Bytes - size
	prefixGrowth := b.projection.codec.EventsPrefixGrowth(uint64(size))
	if b.envelope > remaining || prefixGrowth > remaining-b.envelope {
		return false
	}
	return b.projection.codec.PageSize(&v4.Page{NextCursor: next}) <= remaining-b.envelope-prefixGrowth
}
