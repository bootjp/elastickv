package store

import (
	"bytes"
	"encoding/binary"
	"math"
)

const (
	catalogMutationDelete = 2
	catalogRouteV2        = 2
)

// Mirrors the bounded wire shapes in distribution/catalog.go and
// distribution/catalog_delta.go. The store cannot import distribution: that
// package depends on store. Only fully decoded catalog records are exempt
// from the external snapshot's envelope-shape rejection.
type catalogWireCursor struct {
	data []byte
	pos  int
}

func (c *catalogWireCursor) take(n uint64) ([]byte, bool) {
	length, ok := catalogWireLength(n, len(c.data)-c.pos)
	if !ok {
		return nil, false
	}
	start := c.pos
	c.pos += length
	return c.data[start:c.pos], true
}

func catalogWireLength(n uint64, remaining int) (int, bool) {
	if n > math.MaxInt {
		return 0, false
	}
	length := int(n)
	return length, length <= remaining
}

func (c *catalogWireCursor) byte() (byte, bool) {
	raw, ok := c.take(1)
	if !ok {
		return 0, false
	}
	return raw[0], true
}

func (c *catalogWireCursor) uint64() (uint64, bool) {
	const size = 8
	raw, ok := c.take(size)
	if !ok {
		return 0, false
	}
	return binary.BigEndian.Uint64(raw), true
}

func (c *catalogWireCursor) bytes() ([]byte, bool) {
	n, ok := c.uint64()
	if !ok {
		return nil, false
	}
	return c.take(n)
}

func (c *catalogWireCursor) done() bool { return c.pos == len(c.data) }

func validCatalogDeltaValue(value []byte) bool {
	c, count, ok := catalogDeltaHeader(value)
	if !ok {
		return false
	}
	for range count {
		if !validCatalogDeltaMutation(&c) {
			return false
		}
	}
	return c.done()
}

func catalogDeltaHeader(value []byte) (catalogWireCursor, int, bool) {
	c := catalogWireCursor{data: value}
	version, ok := c.byte()
	if !ok || version != 1 {
		return c, 0, false
	}
	previous, ok := c.uint64()
	if !ok {
		return c, 0, false
	}
	current, ok := c.uint64()
	if !ok || current == 0 || previous != current-1 {
		return c, 0, false
	}
	count, ok := c.uint64()
	const mutationHeaderSize = 1 + 2*8
	if !ok {
		return c, 0, false
	}
	bounded, valid := catalogWireLength(count, (len(value)-c.pos)/mutationHeaderSize)
	return c, bounded, valid
}

func validCatalogDeltaMutation(c *catalogWireCursor) bool {
	op, ok := c.byte()
	if !ok {
		return false
	}
	id, ok := c.uint64()
	if !ok || id == 0 {
		return false
	}
	payload, ok := c.bytes()
	if !ok {
		return false
	}
	switch op {
	case 1:
		return validCatalogRouteValue(payload, id)
	case catalogMutationDelete:
		return len(payload) == 0
	default:
		return false
	}
}

func validCatalogRouteValue(value []byte, expectedID uint64) bool {
	c := catalogWireCursor{data: value}
	version, start, ok := catalogRouteHeader(&c, expectedID)
	return ok && validCatalogRouteEnd(&c, start) && validCatalogRouteTail(&c, version)
}

func catalogRouteHeader(c *catalogWireCursor, expectedID uint64) (byte, []byte, bool) {
	version, ok := c.byte()
	if !ok || version < 1 || version > 3 {
		return 0, nil, false
	}
	if !catalogRouteFields(c, expectedID) {
		return 0, nil, false
	}
	start, ok := c.bytes()
	return version, start, ok
}

func catalogRouteFields(c *catalogWireCursor, expectedID uint64) bool {
	id, ok := c.uint64()
	if !ok || id == 0 || id != expectedID {
		return false
	}
	group, ok := c.uint64()
	if !ok || group == 0 {
		return false
	}
	state, ok := c.byte()
	const maxRouteState = 3
	if !ok || state > maxRouteState {
		return false
	}
	_, ok = c.uint64() // parent route ID
	return ok
}

func validCatalogRouteEnd(c *catalogWireCursor, start []byte) bool {
	flag, ok := c.byte()
	if !ok {
		return false
	}
	if flag == 0 {
		return true
	}
	if flag != 1 {
		return false
	}
	end, ok := c.bytes()
	return ok && bytes.Compare(start, end) < 0
}

func validCatalogRouteTail(c *catalogWireCursor, version byte) bool {
	if version == 1 {
		return c.done()
	}
	if _, ok := c.uint64(); !ok { // split timestamp
		return false
	}
	if version == catalogRouteV2 {
		return c.done()
	}
	staged, ok := c.byte()
	if !ok || staged > 1 {
		return false
	}
	jobID, ok := c.uint64()
	if !ok || (staged == 1) != (jobID != 0) {
		return false
	}
	_, ok = c.uint64() // minimum write timestamp
	return ok && c.done()
}
