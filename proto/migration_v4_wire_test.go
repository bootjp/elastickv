package proto

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	pb "google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

func v4TestWire(t *testing.T, m pb.Message) []byte {
	t.Helper()
	b, err := (pb.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func v4TestDigest(t *testing.T, m pb.Message) []byte {
	t.Helper()
	digest := sha256.Sum256(v4TestWire(t, m))
	return digest[:]
}

func v4TestHeader() *MigrationV4AuthenticatedHeader {
	return &MigrationV4AuthenticatedHeader{
		AuthorityProof: []byte("opaque proof"),
		Header: &MigrationV4JobHeader{
			JobId: 3, SourceGroupId: 1, SourceLineage: []byte("source"),
			TargetGroupId: 2, TargetLineage: []byte("target"),
			OwnershipGeneration: "generation", DescriptorDigest: make([]byte, 32),
			SourceConfigurationIndex: 8, TargetConfigurationIndex: 9, BracketId: 4,
			RouteStart: []byte("d"), RouteEnd: []byte("m"),
			PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
			SourceHoldId: []byte("source-hold"), TargetHoldId: []byte("target-hold"),
			HistoryFloor: 5, FencedCut: 30,
		},
	}
}

func v4TestPage(t *testing.T) *MigrationV4Page {
	t.Helper()
	events := &MigrationV4Events{Events: []*MigrationV4Event{
		{RawKey: []byte("k"), OriginalTs: 20, Kind: MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT},
		{RawKey: []byte("k"), OriginalTs: 10, Kind: MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte{}, ExpireAt: 50},
		{RawKey: []byte("l"), OriginalTs: 25, Kind: MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE},
	}}
	return &MigrationV4Page{
		HeaderDigest: v4TestDigest(t, v4TestHeader().Header), Sequence: 1,
		Terminal: true, EventDigest: v4TestDigest(t, events), OrderedEvents: events,
	}
}

func TestMigrationV4RoundTrip(t *testing.T) {
	header, page := v4TestHeader(), v4TestPage(t)
	seal := &MigrationV4Seal{HeaderDigest: page.HeaderDigest, TerminalSequence: 1,
		RangeEnd: header.Header.PhysicalEnd, EventCount: 3, StreamDigest: page.EventDigest}
	cursor := func(ts uint64) *MigrationV4Cursor { return &MigrationV4Cursor{RawKey: []byte("k"), OriginalTs: ts} }
	empty := &MigrationV4Events{}
	for _, msg := range []pb.Message{
		header, page, seal,
		&MigrationV4HeaderAck{HeaderDigest: page.HeaderDigest},
		&MigrationV4PageAck{HeaderDigest: page.HeaderDigest, Sequence: 1, PageDigest: v4TestDigest(t, page)},
		&MigrationV4SealAck{HeaderDigest: page.HeaderDigest, SealDigest: v4TestDigest(t, seal)},
		&MigrationV4Page{HeaderDigest: page.HeaderDigest, Sequence: 2, PriorCursor: cursor(19), NextCursor: cursor(12),
			EventDigest: v4TestDigest(t, empty), OrderedEvents: empty},
		&MigrationV4Page{HeaderDigest: page.HeaderDigest, Sequence: 1, Terminal: true, OrderedEvents: empty, EventDigest: v4TestDigest(t, empty)},
	} {
		out := msg.ProtoReflect().New().Interface()
		if err := UnmarshalMigrationV4(v4TestWire(t, msg), out); err != nil || !pb.Equal(msg, out) {
			t.Fatalf("%T round trip: %v, got %v", msg, err, out)
		}
	}
}

func TestMigrationV4RetireSourceBracketWire(t *testing.T) {
	digest := bytes.Repeat([]byte{1}, sha256.Size)
	request := &MigrationV4RetireSourceBracketRequest{SourceGroupId: 1, JobId: 7, BracketId: 3, SourceLineage: digest,
		HeaderDigest: digest, ManifestDigest: digest, ActivationDigest: digest, ReceiptDigest: digest}
	check := func(raw []byte, valid bool) {
		t.Helper()
		var decoded MigrationV4RetireSourceBracketRequest
		err := UnmarshalMigrationV4(raw, &decoded)
		if (err == nil) != valid {
			t.Fatalf("unexpected decode verdict for %x: %v", raw, err)
		}
	}
	canonical := v4TestWire(t, request)
	check(canonical, true)
	_, _, size := protowire.ConsumeField(canonical)
	check(append(bytes.Clone(canonical), canonical[:size]...), false)
	check(append(bytes.Clone(canonical[size:]), canonical[:size]...), false)
	check(protowire.AppendVarint(protowire.AppendTag(bytes.Clone(canonical), 219, protowire.VarintType), 1), false)
	check(make([]byte, MaxMigrationV4RetirementBytes+1), false)
	for _, mutate := range []func(*MigrationV4RetireSourceBracketRequest){
		func(m *MigrationV4RetireSourceBracketRequest) { m.JobId = 0 },
		func(m *MigrationV4RetireSourceBracketRequest) { m.SourceGroupId = 0 },
		func(m *MigrationV4RetireSourceBracketRequest) { m.BracketId = 0 },
		func(m *MigrationV4RetireSourceBracketRequest) { m.SourceLineage = make([]byte, sha256.Size) },
		func(m *MigrationV4RetireSourceBracketRequest) { m.ReceiptDigest = digest[:31] },
		func(m *MigrationV4RetireSourceBracketRequest) { m.HeaderDigest = nil },
		func(m *MigrationV4RetireSourceBracketRequest) { m.ActivationDigest = digest[:1] },
		func(m *MigrationV4RetireSourceBracketRequest) { m.ManifestDigest = nil },
	} {
		invalid := pb.CloneOf(request)
		mutate(invalid)
		check(v4TestWire(t, invalid), false)
	}
	id := strings.Repeat("ab", sha256.Size)
	for _, tc := range []struct {
		id    string
		epoch uint64
		valid bool
	}{{id, 2, true}, {id, 0, false}, {"", 2, false}, {"broken", 2, false}, {strings.ToUpper(id), 2, false}} {
		raw := v4TestWire(t, &MigrationV4RetireSourceBracketResult{RetirementId: tc.id, Epoch: tc.epoch})
		err := UnmarshalMigrationV4(raw, new(MigrationV4RetireSourceBracketResult))
		if (err == nil) != tc.valid {
			t.Fatalf("retirement result %q, epoch %d: %v", tc.id, tc.epoch, err)
		}
	}
}

func TestMigrationV4PageCanonicalProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		count := rapid.IntRange(0, 16).Draw(rt, "event_count")
		events := &MigrationV4Events{}
		for i := range count {
			kind := MigrationV4EventKind(rapid.IntRange(1, 3).Draw(rt, fmt.Sprintf("kind_%d", i)))
			event := &MigrationV4Event{
				RawKey:     []byte{byte('a' + i/4)},
				OriginalTs: uint64(100 - i%4),
				Kind:       kind,
			}
			if kind == MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE {
				event.Payload = make([]byte, rapid.IntRange(0, 4).Draw(rt, fmt.Sprintf("payload_length_%d", i)))
				for j := range event.Payload {
					event.Payload[j] = byte(rapid.IntRange(0, 255).Draw(rt, fmt.Sprintf("payload_%d_%d", i, j)))
				}
				event.ExpireAt = uint64(rapid.IntRange(0, 200).Draw(rt, fmt.Sprintf("expiry_%d", i)))
			}
			events.Events = append(events.Events, event)
		}
		eventWire, err := (pb.MarshalOptions{Deterministic: true}).Marshal(events)
		if err != nil {
			rt.Fatal(err)
		}
		digest := sha256.Sum256(eventWire)
		page := &MigrationV4Page{
			HeaderDigest: make([]byte, sha256.Size), Sequence: 1, Terminal: true,
			EventDigest: digest[:], OrderedEvents: events,
		}
		wire, err := (pb.MarshalOptions{Deterministic: true}).Marshal(page)
		if err != nil {
			rt.Fatal(err)
		}
		var decoded MigrationV4Page
		if err := UnmarshalMigrationV4(wire, &decoded); err != nil || !pb.Equal(page, &decoded) {
			rt.Fatalf("canonical round trip: %v", err)
		}
		duplicate := protowire.AppendTag(bytes.Clone(wire), 172, protowire.VarintType)
		duplicate = protowire.AppendVarint(duplicate, page.Sequence)
		if err := UnmarshalMigrationV4(duplicate, &MigrationV4Page{}); err == nil {
			rt.Fatal("accepted duplicate sequence field")
		}
	})
}

func TestMigrationV4InvalidPage(t *testing.T) {
	for name, change := range map[string]func(*MigrationV4Page){
		"unknown kind":               func(p *MigrationV4Page) { p.OrderedEvents.Events[0].Kind = 9 },
		"absence with empty payload": func(p *MigrationV4Page) { p.OrderedEvents.Events[0].Payload = []byte{} },
		"delete expiry":              func(p *MigrationV4Page) { p.OrderedEvents.Events[2].ExpireAt = 1 },
		"value without payload":      func(p *MigrationV4Page) { p.OrderedEvents.Events[1].Payload = nil },
		"conflicting identity":       func(p *MigrationV4Page) { p.OrderedEvents.Events[1].OriginalTs = 20 },
		"reverse key order":          func(p *MigrationV4Page) { p.OrderedEvents.Events[2].RawKey = []byte("j") },
		"sequence gap at start":      func(p *MigrationV4Page) { p.Sequence++ },
		"cursor before event": func(p *MigrationV4Page) {
			p.Terminal = false
			p.NextCursor = &MigrationV4Cursor{RawKey: []byte("k"), OriginalTs: 10}
		},
		"stalled empty page": func(p *MigrationV4Page) {
			p.Sequence, p.Terminal = 2, false
			p.PriorCursor = &MigrationV4Cursor{RawKey: []byte("k"), OriginalTs: 20}
			p.NextCursor, p.OrderedEvents = p.PriorCursor, &MigrationV4Events{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			page := v4TestPage(t)
			change(page)
			page.EventDigest = v4TestDigest(t, page.OrderedEvents)
			if UnmarshalMigrationV4(v4TestWire(t, page), &MigrationV4Page{}) == nil {
				t.Fatal("accepted invalid page")
			}
		})
	}
	page := v4TestPage(t)
	page.EventDigest[0] ^= 1
	if UnmarshalMigrationV4(v4TestWire(t, page), &MigrationV4Page{}) == nil {
		t.Fatal("accepted corrupted event digest")
	}
}

func TestMigrationV4RequiresCanonicalBytes(t *testing.T) {
	h := v4TestHeader()
	wire := v4TestWire(t, h)
	// Normal protobuf decoding silently takes the last proof.
	duplicate := protowire.AppendTag(bytes.Clone(wire), 102, protowire.BytesType)
	duplicate = protowire.AppendBytes(duplicate, []byte("different"))
	h.Header.ProtoReflect().SetUnknown([]byte{0x08, 0x01})
	for _, raw := range [][]byte{duplicate, v4TestWire(t, h)} {
		if UnmarshalMigrationV4(raw, &MigrationV4AuthenticatedHeader{}) == nil {
			t.Fatal("accepted noncanonical header")
		}
	}
}

// Golden fragments from 550d2bc4d (#1535) and c058eb4c7 (#1636).
// Identical bytes at four positions have different historical meanings.
// At request tag 22 the wire types differ. Neither dialect selects v4.
func TestMigrationV4HistoricalCollisions(t *testing.T) {
	for _, fixture := range []struct {
		name string
		wire []byte
	}{
		{"cleanup request expected_source_group_id", []byte{0xb0, 0x01, 1}},
		{"cleanup request mvcc_history_hold", []byte{0xb2, 0x01, 1, 'x'}},
		{"cleanup response retirement_id or mvcc_history_hold", []byte{0x32, 1, 'x'}},
		{"probe kind reclaim or history hold", []byte{0x10, 11}},
		{"probe request retirement_id or mvcc_history_hold", []byte{0xca, 1, 1, 'x'}},
		{"probe response version_adoption_active or mvcc_history_replica", []byte{0x80, 1, 1}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			for _, msg := range []pb.Message{v4TestHeader(), v4TestPage(t), &MigrationV4Seal{
				HeaderDigest: make([]byte, 32), TerminalSequence: 1, StreamDigest: v4TestDigest(t, &MigrationV4Events{}),
			}} {
				// Even a valid v4 body with a legacy field appended must fail.
				mixed := append(v4TestWire(t, msg), fixture.wire...)
				for _, raw := range [][]byte{fixture.wire, mixed} {
					if UnmarshalMigrationV4(raw, msg) == nil {
						t.Fatalf("accepted legacy bytes in %T", msg)
					}
				}
			}
		})
	}
}

func TestMigrationHistoricalWireNumbersPreserved(t *testing.T) {
	// Literal history-hold messages from the schema at c058eb4c7 (#1636).
	for _, tc := range []struct {
		wire []byte
		want pb.Message
	}{
		{[]byte{0xb2, 1, 1, 'x'}, &CleanupMigrationRequest{MvccHistoryHold: []byte("x")}},
		{[]byte{0x32, 1, 'x'}, &CleanupMigrationResponse{MvccHistoryHold: []byte("x")}},
		{[]byte{0x10, 11, 0xca, 1, 1, 'x'}, &ProbeMigrationStateRequest{
			Kind: MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD, MvccHistoryHold: []byte("x"),
		}},
		{[]byte{0x80, 1, 2, 0x88, 1, 3, 0x90, 1, 4, 0x98, 1, 5, 0xa2, 1, 1, 'g', 0xa8, 1, 6}, &ProbeMigrationStateResponse{
			MvccHistoryReplica: 2, MvccHistoryPrepareIndex: 3, MvccHistoryPendingTs: 4, MvccHistoryRetainedTs: 5,
			MvccReclamationGeneration: []byte("g"), MvccReclamationDeleteIndex: 6,
		}},
	} {
		got := tc.want.ProtoReflect().New().Interface()
		if err := pb.Unmarshal(tc.wire, got); err != nil || !pb.Equal(got, tc.want) {
			t.Errorf("%T decoding #1636 bytes %x: got %v, want %v, error %v", got, tc.wire, got, tc.want, err)
		}
	}
}

func TestMigrationV4HeaderConstraints(t *testing.T) {
	for name, change := range map[string]func(*MigrationV4AuthenticatedHeader){
		"missing proof":          func(h *MigrationV4AuthenticatedHeader) { h.AuthorityProof = nil },
		"missing target lineage": func(h *MigrationV4AuthenticatedHeader) { h.Header.TargetLineage = nil },
		"missing source hold":    func(h *MigrationV4AuthenticatedHeader) { h.Header.SourceHoldId = nil },
		"reversed route":         func(h *MigrationV4AuthenticatedHeader) { h.Header.RouteEnd = []byte("a") },
		"empty physical range":   func(h *MigrationV4AuthenticatedHeader) { h.Header.PhysicalEnd = h.Header.PhysicalStart },
		"floor above cut":        func(h *MigrationV4AuthenticatedHeader) { h.Header.HistoryFloor = h.Header.FencedCut + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			h := v4TestHeader()
			change(h)
			if UnmarshalMigrationV4(v4TestWire(t, h), &MigrationV4AuthenticatedHeader{}) == nil {
				t.Fatal("accepted invalid header")
			}
		})
	}
}

func TestMigrationV4EventKindErrors(t *testing.T) {
	for _, tc := range []struct {
		kind MigrationV4EventKind
		want string
	}{
		{MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_UNSPECIFIED, "unknown migration v4 event kind 0"},
		{9, "unknown migration v4 event kind 9"},
	} {
		page := v4TestPage(t)
		page.OrderedEvents.Events[0].Kind = tc.kind
		// The event kind error takes precedence over the stale event digest.
		err := UnmarshalMigrationV4(v4TestWire(t, page), &MigrationV4Page{})
		if err == nil || err.Error() != tc.want {
			t.Errorf("kind %d: got %v, want %q", tc.kind, err, tc.want)
		}
	}
}

func TestMigrationV4EmptySeal(t *testing.T) {
	seal := &MigrationV4Seal{HeaderDigest: make([]byte, sha256.Size)}
	check := func(want string) {
		t.Helper()
		err := UnmarshalMigrationV4(v4TestWire(t, seal), &MigrationV4Seal{})
		if err == nil || err.Error() != want {
			t.Fatalf("got %v, want %q", err, want)
		}
	}
	check("invalid migration v4 empty stream digest")
	seal.StreamDigest = v4TestDigest(t, &MigrationV4Events{})
	check("invalid migration v4 digest or sequence in *proto.MigrationV4Seal")
	seal.TerminalSequence = 1
	if err := UnmarshalMigrationV4(v4TestWire(t, seal), &MigrationV4Seal{}); err != nil {
		t.Fatal(err)
	}
}
