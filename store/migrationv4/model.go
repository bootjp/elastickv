// Package migrationv4 contains the values used to project and stage MVCC history.
package migrationv4

import "bytes"

type EventKind int32

const (
	Value  EventKind = 1
	Delete EventKind = 2
	Absent EventKind = 3
)

type JobHeader struct {
	JobID                    uint64
	SourceGroupID            uint64
	SourceLineage            []byte
	TargetGroupID            uint64
	TargetLineage            []byte
	OwnershipGeneration      string
	DescriptorDigest         []byte
	SourceConfigurationIndex uint64
	TargetConfigurationIndex uint64
	BracketID                uint64
	RouteStart               []byte
	RouteEnd                 []byte
	PhysicalStart            []byte
	PhysicalEnd              []byte
	SourceHoldID             []byte
	TargetHoldID             []byte
	HistoryFloor             uint64
	FencedCut                uint64
}

func (v *JobHeader) Clone() *JobHeader {
	if v == nil {
		return nil
	}
	c := *v
	c.SourceLineage = bytes.Clone(v.SourceLineage)
	c.TargetLineage = bytes.Clone(v.TargetLineage)
	c.DescriptorDigest = bytes.Clone(v.DescriptorDigest)
	c.RouteStart = bytes.Clone(v.RouteStart)
	c.RouteEnd = bytes.Clone(v.RouteEnd)
	c.PhysicalStart = bytes.Clone(v.PhysicalStart)
	c.PhysicalEnd = bytes.Clone(v.PhysicalEnd)
	c.SourceHoldID = bytes.Clone(v.SourceHoldID)
	c.TargetHoldID = bytes.Clone(v.TargetHoldID)
	return &c
}

type AuthenticatedHeader struct {
	Header         *JobHeader
	AuthorityProof []byte
}

func (v *AuthenticatedHeader) Clone() *AuthenticatedHeader {
	if v == nil {
		return nil
	}
	c := *v
	c.Header = v.Header.Clone()
	c.AuthorityProof = bytes.Clone(v.AuthorityProof)
	return &c
}

type Cursor struct {
	RawKey     []byte
	OriginalTS uint64
}

func (v *Cursor) Clone() *Cursor {
	if v == nil {
		return nil
	}
	c := *v
	c.RawKey = bytes.Clone(v.RawKey)
	return &c
}

func (v *Cursor) Equal(o *Cursor) bool {
	if v == nil || o == nil {
		return v == o
	}
	return bytes.Equal(v.RawKey, o.RawKey) &&
		v.OriginalTS == o.OriginalTS
}

type Event struct {
	RawKey     []byte
	OriginalTS uint64
	Kind       EventKind
	Payload    []byte
	ExpireAt   uint64
}

type Events struct {
	Events []*Event
}

type Page struct {
	HeaderDigest  []byte
	Sequence      uint64
	PriorCursor   *Cursor
	NextCursor    *Cursor
	Terminal      bool
	EventDigest   []byte
	OrderedEvents *Events
}

type PageAck struct {
	HeaderDigest []byte
	Sequence     uint64
	PageDigest   []byte
}

type Seal struct {
	HeaderDigest     []byte
	TerminalSequence uint64
	RangeEnd         []byte
	EventCount       uint64
	StreamDigest     []byte
}

func (v *Seal) Clone() *Seal {
	if v == nil {
		return nil
	}
	c := *v
	c.HeaderDigest = bytes.Clone(v.HeaderDigest)
	c.RangeEnd = bytes.Clone(v.RangeEnd)
	c.StreamDigest = bytes.Clone(v.StreamDigest)
	return &c
}

func (v *Seal) Equal(o *Seal) bool {
	if v == nil || o == nil {
		return v == o
	}
	return bytes.Equal(v.HeaderDigest, o.HeaderDigest) &&
		v.TerminalSequence == o.TerminalSequence &&
		bytes.Equal(v.RangeEnd, o.RangeEnd) &&
		v.EventCount == o.EventCount &&
		bytes.Equal(v.StreamDigest, o.StreamDigest)
}

// Key returns the initial scan key for a missing cursor.
func (c *Cursor) Key() []byte {
	if c == nil {
		return nil
	}
	return c.RawKey
}

// Timestamp returns zero for the initial scan position.
func (c *Cursor) Timestamp() uint64 {
	if c == nil {
		return 0
	}
	return c.OriginalTS
}

// Codec is provided by the protocol layer when opening a transfer.
type Codec interface {
	DecodeAuthenticatedHeader([]byte, *AuthenticatedHeader) error
	DecodePage([]byte, *Page) error
	DecodeSeal([]byte, *Seal) error
	EqualJobHeaders(*JobHeader, *JobHeader) bool
	EncodeJobHeader(*JobHeader) ([]byte, error)
	EncodePage(*Page) ([]byte, error)
	EncodeEvents(*Events) ([]byte, error)
	PageSize(*Page) int
	EventSize(*Event) int
	EventsPrefixGrowth(uint64) int
}
