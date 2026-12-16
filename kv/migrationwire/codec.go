// Package migrationwire converts canonical migration messages at the KV boundary.
package migrationwire

import (
	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Codec uses the same deterministic protobuf encoding for persistence, size
// accounting and hashing. Decode methods validate the original bytes first.
type Codec struct{}

var _ v4.Codec = Codec{}

func WireJobHeader(v *v4.JobHeader) *pb.MigrationV4JobHeader {
	if v == nil {
		return nil
	}
	return &pb.MigrationV4JobHeader{
		JobId:                    v.JobID,
		SourceGroupId:            v.SourceGroupID,
		SourceLineage:            v.SourceLineage,
		TargetGroupId:            v.TargetGroupID,
		TargetLineage:            v.TargetLineage,
		OwnershipGeneration:      v.OwnershipGeneration,
		DescriptorDigest:         v.DescriptorDigest,
		SourceConfigurationIndex: v.SourceConfigurationIndex,
		TargetConfigurationIndex: v.TargetConfigurationIndex,
		BracketId:                v.BracketID,
		RouteStart:               v.RouteStart,
		RouteEnd:                 v.RouteEnd,
		PhysicalStart:            v.PhysicalStart,
		PhysicalEnd:              v.PhysicalEnd,
		SourceHoldId:             v.SourceHoldID,
		TargetHoldId:             v.TargetHoldID,
		HistoryFloor:             v.HistoryFloor,
		FencedCut:                v.FencedCut,
	}
}

func DomainJobHeader(v *pb.MigrationV4JobHeader) *v4.JobHeader {
	if v == nil {
		return nil
	}
	return &v4.JobHeader{
		JobID:                    v.JobId,
		SourceGroupID:            v.SourceGroupId,
		SourceLineage:            v.SourceLineage,
		TargetGroupID:            v.TargetGroupId,
		TargetLineage:            v.TargetLineage,
		OwnershipGeneration:      v.OwnershipGeneration,
		DescriptorDigest:         v.DescriptorDigest,
		SourceConfigurationIndex: v.SourceConfigurationIndex,
		TargetConfigurationIndex: v.TargetConfigurationIndex,
		BracketID:                v.BracketId,
		RouteStart:               v.RouteStart,
		RouteEnd:                 v.RouteEnd,
		PhysicalStart:            v.PhysicalStart,
		PhysicalEnd:              v.PhysicalEnd,
		SourceHoldID:             v.SourceHoldId,
		TargetHoldID:             v.TargetHoldId,
		HistoryFloor:             v.HistoryFloor,
		FencedCut:                v.FencedCut,
	}
}

func WireAuthenticatedHeader(v *v4.AuthenticatedHeader) *pb.MigrationV4AuthenticatedHeader {
	if v == nil {
		return nil
	}
	return &pb.MigrationV4AuthenticatedHeader{
		Header:         WireJobHeader(v.Header),
		AuthorityProof: v.AuthorityProof,
	}
}

func domainAuthenticatedHeader(v *pb.MigrationV4AuthenticatedHeader) *v4.AuthenticatedHeader {
	if v == nil {
		return nil
	}
	return &v4.AuthenticatedHeader{
		Header:         DomainJobHeader(v.Header),
		AuthorityProof: v.AuthorityProof,
	}
}

func wireCursor(v *v4.Cursor) *pb.MigrationV4Cursor {
	if v == nil {
		return nil
	}
	return &pb.MigrationV4Cursor{
		RawKey:     v.RawKey,
		OriginalTs: v.OriginalTS,
	}
}

// Proto3 omits zero-length bytes. A present event or cursor still denotes
// an actual key; nil is reserved for unmappable keys by the route selector.
func decodedRawKey(key []byte) []byte {
	if key == nil {
		return []byte{}
	}
	return key
}

func domainCursor(v *pb.MigrationV4Cursor) *v4.Cursor {
	if v == nil {
		return nil
	}
	return &v4.Cursor{
		RawKey:     decodedRawKey(v.RawKey),
		OriginalTS: v.OriginalTs,
	}
}

func WireEvents(v *v4.Events) *pb.MigrationV4Events {
	if v == nil {
		return nil
	}
	events := make([]*pb.MigrationV4Event, len(v.Events))
	values := make([]pb.MigrationV4Event, len(v.Events))
	for i, e := range v.Events {
		if e == nil {
			continue
		}
		values[i] = pb.MigrationV4Event{
			RawKey: e.RawKey, OriginalTs: e.OriginalTS, Kind: pb.MigrationV4EventKind(e.Kind),
			Payload: e.Payload, ExpireAt: e.ExpireAt,
		}
		events[i] = &values[i]
	}
	return &pb.MigrationV4Events{Events: events}
}

func DomainEvents(v *pb.MigrationV4Events) *v4.Events {
	if v == nil {
		return nil
	}
	events := make([]*v4.Event, len(v.Events))
	values := make([]v4.Event, len(v.Events))
	for i, e := range v.Events {
		if e == nil {
			continue
		}
		values[i] = v4.Event{
			RawKey: decodedRawKey(e.RawKey), OriginalTS: e.OriginalTs, Kind: v4.EventKind(e.Kind),
			Payload: e.Payload, ExpireAt: e.ExpireAt,
		}
		events[i] = &values[i]
	}
	return &v4.Events{Events: events}
}

func WirePage(v *v4.Page) *pb.MigrationV4Page {
	if v == nil {
		return nil
	}
	return &pb.MigrationV4Page{
		HeaderDigest:  v.HeaderDigest,
		Sequence:      v.Sequence,
		PriorCursor:   wireCursor(v.PriorCursor),
		NextCursor:    wireCursor(v.NextCursor),
		Terminal:      v.Terminal,
		EventDigest:   v.EventDigest,
		OrderedEvents: WireEvents(v.OrderedEvents),
	}
}

func domainPage(v *pb.MigrationV4Page) *v4.Page {
	if v == nil {
		return nil
	}
	return &v4.Page{
		HeaderDigest:  v.HeaderDigest,
		Sequence:      v.Sequence,
		PriorCursor:   domainCursor(v.PriorCursor),
		NextCursor:    domainCursor(v.NextCursor),
		Terminal:      v.Terminal,
		EventDigest:   v.EventDigest,
		OrderedEvents: DomainEvents(v.OrderedEvents),
	}
}

func WireSeal(v *v4.Seal) *pb.MigrationV4Seal {
	if v == nil {
		return nil
	}
	return &pb.MigrationV4Seal{
		HeaderDigest:     v.HeaderDigest,
		TerminalSequence: v.TerminalSequence,
		RangeEnd:         v.RangeEnd,
		EventCount:       v.EventCount,
		StreamDigest:     v.StreamDigest,
	}
}

func domainSeal(v *pb.MigrationV4Seal) *v4.Seal {
	if v == nil {
		return nil
	}
	return &v4.Seal{
		HeaderDigest:     v.HeaderDigest,
		TerminalSequence: v.TerminalSequence,
		RangeEnd:         v.RangeEnd,
		EventCount:       v.EventCount,
		StreamDigest:     v.StreamDigest,
	}
}

func (Codec) DecodeAuthenticatedHeader(raw []byte, dst *v4.AuthenticatedHeader) error {
	var msg pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(raw, &msg); err != nil {
		return errors.WithStack(err)
	}
	*dst = *domainAuthenticatedHeader(&msg)
	return nil
}

func (Codec) DecodePage(raw []byte, dst *v4.Page) error {
	var msg pb.MigrationV4Page
	if err := pb.UnmarshalMigrationV4(raw, &msg); err != nil {
		return errors.WithStack(err)
	}
	*dst = *domainPage(&msg)
	return nil
}

func (Codec) DecodeSeal(raw []byte, dst *v4.Seal) error {
	var msg pb.MigrationV4Seal
	if err := pb.UnmarshalMigrationV4(raw, &msg); err != nil {
		return errors.WithStack(err)
	}
	*dst = *domainSeal(&msg)
	return nil
}

func (Codec) EqualJobHeaders(a, b *v4.JobHeader) bool {
	return proto.Equal(WireJobHeader(a), WireJobHeader(b))
}

func marshalCanonical(msg proto.Message) ([]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	return raw, errors.WithStack(err)
}

func (Codec) EncodeJobHeader(v *v4.JobHeader) ([]byte, error) {
	return marshalCanonical(WireJobHeader(v))
}

func (Codec) EncodePage(v *v4.Page) ([]byte, error) {
	return marshalCanonical(WirePage(v))
}

func (Codec) EncodeEvents(v *v4.Events) ([]byte, error) {
	return marshalCanonical(WireEvents(v))
}

func (Codec) EventsPrefixGrowth(size uint64) int { return protowire.SizeVarint(size) - 1 }
