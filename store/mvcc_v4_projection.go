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

const v4AttemptReceiptPrefix = "!txn|meta|attempt|"

func (p *v4AliasProjection) selectedRoutes(key []byte, ts uint64) (base, delta bool, err error) {
	if ts > p.cut || !p.containsPosition(key) {
		return false, false, nil
	}
	// A receipt key stores SHA256(primary), not a route key. Neither
	// selecting it by digest nor silently skipping it proves ownership.
	if bytes.HasPrefix(key, []byte(v4AttemptReceiptPrefix)) {
		return false, false, errors.Wrap(ErrMigrationOwnership, "transaction attempt receipt requires verified primary mapping")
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
	return c.OriginalTS != 0 && c.OriginalTS <= p.cut && p.containsPosition(c.RawKey)
}

func (p *v4AliasProjection) validateProjectedEvents(page *v4.Page) error {
	prior := page.PriorCursor
	for _, e := range page.OrderedEvents.Events {
		if !p.acceptsEvent(e) || prior != nil && bytes.Equal(e.RawKey, prior.RawKey) && prior.OriginalTS <= p.floor {
			return errV4Stream
		}
		prior = &v4.Cursor{RawKey: e.RawKey, OriginalTS: e.OriginalTS}
	}
	return nil
}

// MigrationV4PageLimits bounds one transfer page. ScanRows and KeyBytes bound
// the local scan, including discarded positions. Bytes limits the complete encoded page.
type MigrationV4PageLimits struct{ ScanRows, Rows, KeyBytes, Bytes int }

func (l MigrationV4PageLimits) valid() bool {
	return l.ScanRows > 0 && l.Rows > 0 && l.KeyBytes > 0 && l.Bytes > 0
}
