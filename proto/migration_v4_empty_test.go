package proto

import (
	"crypto/sha256"
	"testing"
)

func TestMigrationV4EmptyKeyPage(t *testing.T) {
	cursor := func(ts uint64) *MigrationV4Cursor {
		return &MigrationV4Cursor{OriginalTs: ts}
	}
	for _, tc := range []struct {
		name     string
		sequence uint64
		prior    *MigrationV4Cursor
		versions []uint64
		next     *MigrationV4Cursor
		terminal bool
		valid    bool
	}{
		{"first page", 1, nil, []uint64{30, 20}, cursor(20), false, true},
		{"scan before first event", 1, nil, nil, cursor(30), false, true},
		{"resume empty key", 2, cursor(20), []uint64{10}, nil, true, true},
		{"missing prior cursor", 2, nil, []uint64{10}, nil, true, false},
		{"missing next cursor", 1, nil, []uint64{10}, nil, false, false},
		{"zero event timestamp", 1, nil, []uint64{0}, nil, true, false},
		{"zero prior timestamp", 2, cursor(0), nil, nil, true, false},
		{"zero next timestamp", 1, nil, nil, cursor(0), false, false},
		{"repeated prior position", 2, cursor(20), []uint64{20}, nil, true, false},
		{"increasing timestamps", 1, nil, []uint64{10, 20}, nil, true, false},
		{"event past next cursor", 1, nil, []uint64{10}, cursor(20), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &MigrationV4Events{}
			for _, ts := range tc.versions {
				events.Events = append(events.Events, &MigrationV4Event{
					OriginalTs: ts, Kind: MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE,
				})
			}
			page := &MigrationV4Page{
				HeaderDigest: make([]byte, sha256.Size), Sequence: tc.sequence,
				PriorCursor: tc.prior, NextCursor: tc.next, Terminal: tc.terminal,
				OrderedEvents: events, EventDigest: v4TestDigest(t, events),
			}
			err := UnmarshalMigrationV4(v4TestWire(t, page), new(MigrationV4Page))
			if (err == nil) != tc.valid {
				t.Fatalf("UnmarshalMigrationV4 returned %v, want valid=%t", err, tc.valid)
			}
		})
	}
}
