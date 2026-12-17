package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"testing"

	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func sealBudgetJob(bracket uint64) *v4Staging {
	h := &v4.JobHeader{JobID: 1, BracketID: bracket}
	return &v4Staging{
		v4AliasProjection: &v4AliasProjection{codec: migrationwire.Codec{}, end: bytes.Repeat([]byte("z"), 128)},
		job:               v4JobKey(h), identity: h, header: []byte("header"),
	}
}

func TestV4MeasuredAdmissionAcrossReplicas(t *testing.T) {
	for backend, factory := range absenceTestStores(t) {
		t.Run(backend, func(t *testing.T) {
			var expected []byte
			for _, size := range []int{0, 32, 4096} {
				db := factory(t)
				st := raftMetadata(t, db)
				apply := raftEntryApplier(t, db).ApplyRaftEntry
				job := sealBudgetJob(1)
				profile := MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}
				require.NoError(t, apply(t.Context(), 1, func(ctx context.Context) error {
					if size != 0 {
						key := bytes.Repeat([]byte{1}, v4PreparedKeyBytes)
						copy(key, baselinePreparedRawPrefix[len(RaftControlMetadataPrefix):])
						if err := stageV4Metadata(ctx, st, key, make([]byte, size)); err != nil {
							return err
						}
					}
					return job.reserveHeader(ctx, st, profile)
				}))
				ledger, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
				require.NoError(t, err)
				if size == 0 {
					expected = bytes.Clone(ledger)
				}
				require.Equal(t, expected, ledger)
				require.NoError(t, apply(t.Context(), 2, func(ctx context.Context) error {
					return stageV4Metadata(ctx, st, []byte("other"), make([]byte, 2048))
				}))
				original := maxSnapshotValueSize
				maxSnapshotValueSize = int(binary.BigEndian.Uint64(ledger[8:])) + 1024
				err = apply(t.Context(), 3, func(ctx context.Context) error {
					page := &v4.Page{Sequence: 1, OrderedEvents: &v4.Events{}}
					return job.appendPage(ctx, st, page, []byte("page"), sha256.Sum256([]byte("page")), 0, false, profile)
				})
				maxSnapshotValueSize = original
				require.ErrorIs(t, err, ErrInvalidExportBudget)
			}
		})
	}
}

func TestV4InterleavedSealReservations(t *testing.T) {
	for backend, factory := range absenceTestStores(t) {
		for _, limit := range []string{"measured-bytes", "certified-slots"} {
			t.Run(backend+"/"+limit, func(t *testing.T) {
				db := factory(t)
				st := raftMetadata(t, db)
				a, b := sealBudgetJob(1), sealBudgetJob(2)
				if limit == "certified-slots" {
					a = certifiedSealJob(t, 1)
					b = certifiedSealJob(t, 2)
				}
				seal, err := proto.Marshal(&pb.MigrationV4Seal{
					HeaderDigest: make([]byte, sha256.Size), StreamDigest: make([]byte, sha256.Size),
					TerminalSequence: math.MaxUint64, EventCount: math.MaxUint64, RangeEnd: a.end,
				})
				require.NoError(t, err)
				page := &v4.Page{Sequence: 1, OrderedEvents: &v4.Events{}}
				rawPage := make([]byte, a.terminalRecordBytes(1, nil)-sha256.Size)
				apply := func(ctx context.Context, index uint64, fn func(context.Context) error) error {
					return raftEntryApplier(t, db).ApplyRaftEntry(ctx, 8+index, fn)
				}
				if limit == "certified-slots" {
					participantBackend(t, db, "target").seed(t, "target")
					budget := newV4ControlBudget()
					budget.certified = true
					budget.records = 10
					budget.remainingBytes -= 1024
					require.NoError(t, apply(t.Context(), 1, func(ctx context.Context) error {
						return budget.stage(ctx, st)
					}))
				} else {
					// Exactly two sets of header, profile, progress, seal and page.
					perBracket := 5*(v4ControlFieldPairBytes+len(a.key('h', 0))) + len(a.header) +
						v4ProfileBytes + v4ProgressBytes + len(seal) + sha256.Size + len(rawPage)
					original := maxSnapshotValueSize
					maxSnapshotValueSize = v4PreparedReservation + 2*v4ControlFieldPairBytes + len(v4ControlBudgetKey) + v4ControlBudgetBytes + 2*perBracket
					t.Cleanup(func() { maxSnapshotValueSize = original })
				}
				profile := MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}
				for i, job := range []*v4Staging{a, b} {
					require.NoError(t, apply(t.Context(), uint64(2+i), func(ctx context.Context) error {
						return job.reserveHeader(ctx, st, profile)
					}))
				}
				for i, job := range []*v4Staging{b, a} {
					require.NoError(t, apply(t.Context(), uint64(4+i), func(ctx context.Context) error {
						return job.appendPage(ctx, st, page, rawPage, sha256.Sum256(rawPage), 0, false, profile)
					}))
				}
				page.Sequence++
				err = apply(t.Context(), 6, func(ctx context.Context) error {
					return a.appendPage(ctx, st, page, rawPage, sha256.Sum256(rawPage), 0, false, profile)
				})
				if limit == "certified-slots" {
					// Dedicated pages reuse the existing layout slot.
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrInvalidExportBudget)
				}
				require.ErrorIs(t, apply(t.Context(), 7, func(ctx context.Context) error {
					return sealBudgetJob(3).reserveHeader(ctx, st, profile)
				}), ErrInvalidExportBudget)
				for i, job := range []*v4Staging{b, a, b} {
					require.NoError(t, apply(t.Context(), uint64(7+i), func(ctx context.Context) error {
						tr := &MigrationV4Transfer{ctx: ctx, st: st, job: job}
						return tr.persistProjectedSeal(seal)
					}))
					got, err := readV4Metadata(t.Context(), st, job.key('s', 0))
					require.NoError(t, err)
					require.Equal(t, seal, got)
				}
				require.ErrorIs(t, apply(t.Context(), 10, func(ctx context.Context) error {
					tr := &MigrationV4Transfer{ctx: ctx, st: st, job: b}
					return tr.persistProjectedSeal(seal[:len(seal)-1])
				}), errV4Stream)
			})
		}
	}
}

func certifiedSealJob(t *testing.T, id uint64) *v4Staging {
	t.Helper()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = id, "held"
	job, _ := v4StageFixture(t, h)
	return job
}

func TestV4MeasuredSealReplacementAfterGrowth(t *testing.T) {
	for backend, factory := range absenceTestStores(t) {
		t.Run(backend, func(t *testing.T) {
			db := factory(t)
			st := raftMetadata(t, db)
			apply := raftEntryApplier(t, db).ApplyRaftEntry
			job := sealBudgetJob(1)
			require.NoError(t, apply(t.Context(), 1, func(ctx context.Context) error {
				return job.reserveHeader(ctx, st, MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024})
			}))
			ledger, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
			require.NoError(t, err)
			original := maxSnapshotValueSize
			t.Cleanup(func() { maxSnapshotValueSize = original })
			maxSnapshotValueSize = v4ControlFieldPairBytes + int(binary.BigEndian.Uint64(ledger[v4SequenceBytes:]))

			raw := []byte("seal")
			other := []byte("other")
			savings := v4SealReservationBytes(len(job.end)) - len(raw)
			require.NoError(t, apply(t.Context(), 2, func(ctx context.Context) error {
				return stageV4Metadata(ctx, st, other, make([]byte, savings-v4ControlFieldPairBytes-len(other)))
			}))
			writeSeal := func(ctx context.Context) error {
				tr := &MigrationV4Transfer{ctx: ctx, st: st, job: job}
				return tr.persistProjectedSeal(raw)
			}
			maxSnapshotValueSize--
			require.ErrorIs(t, apply(t.Context(), 3, writeSeal), ErrInvalidExportBudget)
			maxSnapshotValueSize++
			require.NoError(t, apply(t.Context(), 3, writeSeal))
			got, err := readV4Metadata(t.Context(), st, job.key('s', 0))
			require.NoError(t, err)
			require.Equal(t, raw, got)
			_, err = readV4Metadata(t.Context(), st, job.key('r', 0))
			require.ErrorIs(t, err, ErrKeyNotFound)
			final, err := readV4Metadata(t.Context(), st, []byte(v4ControlBudgetKey))
			require.NoError(t, err)
			require.Equal(t, binary.BigEndian.Uint64(ledger[v4SequenceBytes:]), binary.BigEndian.Uint64(final[v4SequenceBytes:]))
		})
	}
}

func TestV4LegacySealPaysAtFirstWrite(t *testing.T) {
	db := newMVCCStore()
	job := sealBudgetJob(1)
	raw := []byte("legacy seal")
	for _, index := range []uint64{1, 2} {
		require.NoError(t, db.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
			tr := &MigrationV4Transfer{ctx: ctx, st: db, job: job}
			return tr.persistProjectedSeal(raw)
		}))
		ledger, err := readV4Metadata(t.Context(), db, []byte(v4ControlBudgetKey))
		require.NoError(t, err)
		require.Equal(t, uint64(3), binary.BigEndian.Uint64(ledger))
		wantBytes := v4PreparedReservation + 2*v4ControlFieldPairBytes + len(v4ControlBudgetKey) + v4ControlBudgetBytes + len(job.key('s', 0)) + len(raw)
		require.Equal(t, uint64(wantBytes), binary.BigEndian.Uint64(ledger[8:]))
	}
}

func TestV4HeaderRequiresSealCapacity(t *testing.T) {
	for _, limit := range []string{"one-slot-short", "one-byte-short"} {
		t.Run(limit, func(t *testing.T) {
			db := newMVCCStore()
			job := sealBudgetJob(1)
			budget := newV4ControlBudget()
			budget.certified = true
			if limit == "one-slot-short" {
				budget.records = 4
			} else {
				openBytes := 5*(v4ControlFieldPairBytes+len(job.key('h', 0))) + len(job.header) + job.terminalRecordBytes(1, nil) +
					v4ProfileBytes + v4ProgressBytes + v4SealReservationBytes(len(job.end))
				budget.remainingBytes = int64(openBytes - 1)
			}
			require.NoError(t, db.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
				return budget.stage(ctx, db)
			}))
			profile := MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}
			require.ErrorIs(t, db.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
				return job.reserveHeader(ctx, db, profile)
			}), ErrInvalidExportBudget)
			_, err := readV4Metadata(t.Context(), db, job.key('h', 0))
			require.ErrorIs(t, err, ErrKeyNotFound)
		})
	}
}
