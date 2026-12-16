package migrationwire

import (
	"bytes"
	"crypto/sha256"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestDomainPagePreservesEmptyRouteKey(t *testing.T) {
	page := &pb.MigrationV4Page{
		NextCursor:    &pb.MigrationV4Cursor{RawKey: []byte{}, OriginalTs: 1},
		OrderedEvents: &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{{RawKey: []byte{}, OriginalTs: 1}}},
	}
	var decoded pb.MigrationV4Page
	require.NoError(t, proto.Unmarshal(canonical(t, page), &decoded))
	got := domainPage(&decoded)
	require.Equal(t, []byte{}, got.OrderedEvents.Events[0].RawKey)
	require.Equal(t, []byte{}, got.NextCursor.RawKey)
	require.Nil(t, got.PriorCursor)
}

func canonical(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	require.NoError(t, err)
	return raw
}

func TestHeaderPreservesCanonicalDigestInput(t *testing.T) {
	h := &pb.MigrationV4JobHeader{
		JobId: 1, SourceGroupId: 2, TargetGroupId: 3, BracketId: 4,
		SourceLineage: []byte("source"), TargetLineage: []byte("target"),
		OwnershipGeneration: "generation", DescriptorDigest: bytes.Repeat([]byte{5}, sha256.Size),
		SourceConfigurationIndex: 6, TargetConfigurationIndex: 7,
		RouteStart: []byte("b"), RouteEnd: []byte("c"), PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
		SourceHoldId: []byte("source hold"), TargetHoldId: []byte("target hold"), HistoryFloor: 8, FencedCut: 9,
	}
	auth := &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("proof")}
	var decoded v4.AuthenticatedHeader
	codec := Codec{}
	require.NoError(t, codec.DecodeAuthenticatedHeader(canonical(t, auth), &decoded))
	require.Equal(t, auth.AuthorityProof, decoded.AuthorityProof)
	encoded, err := codec.EncodeJobHeader(decoded.Header)
	require.NoError(t, err)
	require.Equal(t, canonical(t, h), encoded)
}

func TestPagePreservesCanonicalEventsAndCursors(t *testing.T) {
	events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{
		{RawKey: []byte("b"), OriginalTs: 4, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte{}, ExpireAt: 11},
		{RawKey: []byte("b"), OriginalTs: 3, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE},
		{RawKey: []byte("c"), OriginalTs: 2, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT},
		{RawKey: []byte("d"), OriginalTs: 1, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: bytes.Repeat([]byte("v"), 128)},
	}}
	eventBytes := canonical(t, events)
	digest := sha256.Sum256(eventBytes)
	page := &pb.MigrationV4Page{HeaderDigest: bytes.Repeat([]byte{7}, sha256.Size), Sequence: 2,
		PriorCursor: &pb.MigrationV4Cursor{RawKey: []byte("a"), OriginalTs: 5},
		NextCursor:  &pb.MigrationV4Cursor{RawKey: []byte("d"), OriginalTs: 1},
		EventDigest: digest[:], OrderedEvents: events}
	raw := canonical(t, page)
	var decoded v4.Page
	codec := Codec{}
	require.NoError(t, codec.DecodePage(raw, &decoded))
	require.Equal(t, v4.Value, decoded.OrderedEvents.Events[0].Kind)
	require.Equal(t, v4.Delete, decoded.OrderedEvents.Events[1].Kind)
	require.Equal(t, v4.Absent, decoded.OrderedEvents.Events[2].Kind)
	got, err := codec.EncodeEvents(decoded.OrderedEvents)
	require.NoError(t, err)
	require.Equal(t, eventBytes, got)
	got, err = codec.EncodePage(&decoded)
	require.NoError(t, err)
	require.Equal(t, raw, got)
	require.Equal(t, len(raw), codec.PageSize(&decoded))
	for i, e := range events.Events {
		require.Equal(t, proto.Size(&pb.MigrationV4Events{Events: []*pb.MigrationV4Event{e}}), codec.EventSize(decoded.OrderedEvents.Events[i]))
	}
	page.NextCursor.ProtoReflect().SetUnknown([]byte{0x08, 0x01})
	require.Error(t, codec.DecodePage(canonical(t, page), &decoded))
}

func TestPageSizeMatchesWireAcrossEventCounts(t *testing.T) {
	codec := Codec{}
	for _, count := range []int{0, 1, 127, 128, 1024} {
		events := &v4.Events{}
		for i := range count {
			var payload []byte
			switch i % 3 {
			case 0:
				payload = []byte{}
			case 1:
				payload = bytes.Repeat([]byte{'v'}, i%129)
			}
			event := &v4.Event{RawKey: []byte{byte(i), byte(i >> 8)}, OriginalTS: uint64(i + 1),
				Kind: v4.EventKind(i%3 + 1), Payload: payload, ExpireAt: uint64(i % 7)}
			events.Events = append(events.Events, event)
			wireEvent := WireEvents(&v4.Events{Events: []*v4.Event{event}})
			require.Equal(t, proto.Size(wireEvent), codec.EventSize(event))
		}
		page := &v4.Page{HeaderDigest: bytes.Repeat([]byte{1}, sha256.Size), Sequence: 3,
			PriorCursor: &v4.Cursor{RawKey: []byte("a"), OriginalTS: 9},
			NextCursor:  &v4.Cursor{RawKey: []byte("z"), OriginalTS: 1},
			Terminal:    count%2 == 0, EventDigest: bytes.Repeat([]byte{2}, sha256.Size), OrderedEvents: events}
		require.Equal(t, proto.Size(WirePage(page)), codec.PageSize(page))
		require.Zero(t, testing.AllocsPerRun(100, func() { codec.PageSize(page) }))
		page.PriorCursor, page.NextCursor = nil, nil
		require.Equal(t, proto.Size(WirePage(page)), codec.PageSize(page))
		if count == 1024 {
			wire := WireEvents(events)
			var wireResult *pb.MigrationV4Events
			var domainResult *v4.Events
			require.LessOrEqual(t, testing.AllocsPerRun(10, func() { wireResult = WireEvents(events) }), float64(6))
			require.LessOrEqual(t, testing.AllocsPerRun(10, func() { domainResult = DomainEvents(wire) }), float64(6))
			require.Len(t, wireResult.Events, count)
			require.Len(t, domainResult.Events, count)
			validEvents := &v4.Events{}
			for i := range count {
				validEvents.Events = append(validEvents.Events, &v4.Event{
					RawKey: []byte{byte(i >> 8), byte(i)}, OriginalTS: 1, Kind: v4.Value, Payload: []byte{'v'},
				})
			}
			eventBytes, err := codec.EncodeEvents(validEvents)
			require.NoError(t, err)
			digest := sha256.Sum256(eventBytes)
			transferPage := &v4.Page{HeaderDigest: page.HeaderDigest, Sequence: 1,
				Terminal: true, EventDigest: digest[:], OrderedEvents: validEvents}
			var encoded []byte
			encodeAllocs := testing.AllocsPerRun(10, func() { encoded, _ = codec.EncodePage(transferPage) })
			require.LessOrEqual(t, encodeAllocs, float64(10))
			var decoded v4.Page
			var direct pb.MigrationV4Page
			directAllocs := testing.AllocsPerRun(10, func() {
				require.NoError(t, pb.UnmarshalMigrationV4(encoded, &direct))
			})
			decodeAllocs := testing.AllocsPerRun(10, func() {
				require.NoError(t, codec.DecodePage(encoded, &decoded))
			})
			require.LessOrEqual(t, decodeAllocs-directAllocs, float64(10))
			require.Len(t, decoded.OrderedEvents.Events, count)
		}
	}
}

func TestStoredRetirementMatchesCanonicalWire(t *testing.T) {
	digest := bytes.Repeat([]byte{1}, sha256.Size)
	req := &pb.MigrationV4RetireSourceBracketRequest{
		SourceGroupId: 12345, SourceLineage: digest, JobId: 222, BracketId: ^uint64(0),
		ActivationDigest: digest, ManifestDigest: digest, HeaderDigest: digest, ReceiptDigest: digest,
	}
	raw := canonical(t, req)
	ref, err := DecodeRetirementReference(raw)
	require.NoError(t, err)
	slot := ref.SlotID()
	require.Equal(t, "eaebbdf2ad028eec72be40b289e95ae61730c2ddc0d2c65d17a168608d587d7d", slot)
	check := func(data []byte) {
		t.Helper()
		r, err := DecodeRetirementReference(data)
		want := err == nil && r.SlotID() == slot && r.JobID == req.JobId && r.SourceGroupID == req.SourceGroupId
		require.Equal(t, want, v4.MatchesStoredRetirement(data, slot, req.JobId, req.SourceGroupId))
	}
	check(raw)
	for i := range raw {
		check(raw[:i])
		changed := bytes.Clone(raw)
		changed[i] ^= 0x80
		check(changed)
	}
	check(append(bytes.Clone(raw), raw...))
	require.False(t, v4.MatchesStoredRetirement(raw, slot, ref.JobID+1, ref.SourceGroupID))
	require.False(t, v4.MatchesStoredRetirement(raw, slot, ref.JobID, ref.SourceGroupID+1))
	require.False(t, v4.MatchesStoredRetirement(raw, "", ref.JobID, ref.SourceGroupID))
	clear(raw)
	require.Equal(t, canonical(t, req), ref.Canonical)
	require.Equal(t, slot, ref.SlotID())
}
