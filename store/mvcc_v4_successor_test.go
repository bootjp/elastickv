package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/kv/migrationwire"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4InterleavedTerminalPageReservation(t *testing.T) {
	for backend, factory := range absenceTestStores(t) {
		for _, limit := range []string{"measured-bytes", "certified-bytes", "certified-slots"} {
			t.Run(backend+"/"+limit, func(t *testing.T) {
				db := factory(t)
				st := raftMetadata(t, db)
				apply := raftEntryApplier(t, db).ApplyRaftEntry
				a, b := sealBudgetJob(1), sealBudgetJob(2)
				a.codec, b.codec = migrationwire.Codec{}, migrationwire.Codec{}
				profile := MigrationV4PageLimits{ScanRows: 1, Rows: 1, KeyBytes: 256, Bytes: 1024}
				for i, job := range []*v4Staging{a, b} {
					require.NoError(t, apply(t.Context(), uint64(i+1), func(ctx context.Context) error {
						return job.reserveHeader(ctx, st, profile)
					}))
				}
				cursor := &v4.Cursor{RawKey: []byte("k"), OriginalTS: 1}
				empty := sha256.Sum256(nil)
				first := &v4.Page{Sequence: 1, HeaderDigest: a.headerDigest[:], NextCursor: cursor, EventDigest: empty[:], OrderedEvents: &v4.Events{}}
				last := &v4.Page{Sequence: 2, HeaderDigest: a.headerDigest[:], PriorCursor: cursor, Terminal: true, EventDigest: empty[:], OrderedEvents: &v4.Events{}}
				// Model control-backed streams that predate dedicated storage.
				first.Sequence, last.Sequence = 2, 3
				firstRaw, err := a.codec.EncodePage(first)
				require.NoError(t, err)
				lastRaw, err := a.codec.EncodePage(last)
				require.NoError(t, err)
				pageBytes := 2*(v4ControlFieldPairBytes+len(a.key('p', 1))+sha256.Size) + len(firstRaw) + len(lastRaw)
				pageBytes -= v4ControlFieldPairBytes + len(a.key('t', 0)) + a.terminalRecordBytes(1, nil)
				if limit == "measured-bytes" {
					ledger, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
					require.NoError(t, err)
					original := maxSnapshotValueSize
					t.Cleanup(func() { maxSnapshotValueSize = original })
					maxSnapshotValueSize = v4ControlFieldPairBytes + int(binary.BigEndian.Uint64(ledger[8:])) + pageBytes
				} else {
					budget := newV4ControlBudget()
					budget.certified = true
					if limit == "certified-slots" {
						budget.records = 1
					} else {
						budget.remainingBytes = int64(pageBytes)
					}
					require.NoError(t, apply(t.Context(), 3, func(ctx context.Context) error {
						return budget.stage(ctx, st)
					}))
				}
				appendPage := func(index uint64, job *v4Staging, page *v4.Page, raw []byte) error {
					return apply(t.Context(), index, func(ctx context.Context) error {
						return job.appendPage(ctx, st, page, raw, sha256.Sum256(raw), 0, false, profile)
					})
				}
				// A nonempty page also needs its directory record. Its own
				// page fits, but accepting it would strand the stream.
				nonempty := *first
				nonempty.OrderedEvents = &v4.Events{Events: []*v4.Event{{RawKey: cursor.RawKey, OriginalTS: 1}}}
				eventRaw, err := a.codec.EncodePage(&nonempty)
				require.NoError(t, err)
				require.ErrorIs(t, appendPage(4, a, &nonempty, eventRaw), ErrInvalidExportBudget)
				require.NoError(t, appendPage(4, a, first, firstRaw))
				charged, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
				require.NoError(t, err)
				// B can finish, but cannot spend A's terminal reservation.
				require.ErrorIs(t, appendPage(5, b, first, firstRaw), ErrInvalidExportBudget)
				other := *last
				other.Sequence, other.PriorCursor = 2, nil
				otherRaw, err := b.codec.EncodePage(&other)
				require.NoError(t, err)
				require.NoError(t, appendPage(5, b, &other, otherRaw))
				require.NoError(t, appendPage(6, a, last, lastRaw))
				_, err = readV4Metadata(t.Context(), st, a.key('t', 0))
				require.ErrorIs(t, err, ErrKeyNotFound)
				final, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
				require.NoError(t, err)
				require.Equal(t, charged, final)
			})
		}
	}
}
