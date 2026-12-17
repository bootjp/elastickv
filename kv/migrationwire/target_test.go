package migrationwire

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

type targetFixture struct {
	header    []byte
	digest    [32]byte
	page      []byte
	seal      []byte
	authority store.MigrationV4TransferAuthority
}

func targetStream(t *testing.T, generation string) targetFixture {
	t.Helper()
	h := &pb.MigrationV4JobHeader{
		JobId: 1, SourceGroupId: 2, TargetGroupId: 3, BracketId: 4,
		SourceLineage: []byte("source"), TargetLineage: []byte("target"),
		OwnershipGeneration: generation, DescriptorDigest: make([]byte, sha256.Size),
		SourceConfigurationIndex: 6, TargetConfigurationIndex: 7,
		RouteStart: []byte("b"), RouteEnd: []byte("c"), PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
		SourceHoldId: []byte("source hold"), TargetHoldId: []byte("target hold"), HistoryFloor: 8, FencedCut: 9,
	}
	f := targetFixture{digest: sha256.Sum256(canonical(t, h))}
	f.header = canonical(t, &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("proof")})
	var auth v4.AuthenticatedHeader
	require.NoError(t, (Codec{}).DecodeAuthenticatedHeader(f.header, &auth))
	events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{{
		RawKey: []byte("b"), OriginalTs: 9, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("value"),
	}}}
	sum := sha256.Sum256(canonical(t, events))
	f.page = canonical(t, &pb.MigrationV4Page{HeaderDigest: f.digest[:], Sequence: 1, Terminal: true, EventDigest: sum[:], OrderedEvents: events})
	f.seal = canonical(t, &pb.MigrationV4Seal{HeaderDigest: f.digest[:], TerminalSequence: 1, EventCount: 1, RangeEnd: h.PhysicalEnd, StreamDigest: sum[:]})
	f.authority = store.MigrationV4TransferAuthority{
		Codec: Codec{}, Projection: &store.MigrationV4BracketProjection{Header: auth.Header, SelectKey: func(key []byte) (bool, error) { return string(key) == "b", nil }},
		VerifyHeader: func(*v4.AuthenticatedHeader) error { return nil },
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
			return store.MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}, nil
		},
		SourcePageEvidence: func(context.Context, [32]byte, uint64, store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
			return store.MigrationV4PageEvidence{Digest: sha256.Sum256(f.page)}, nil
		},
	}
	return f
}

type targetStore interface {
	store.MVCCStore
	store.RaftControlMetadataStore
	store.RaftEntryApplier
}

func TestV4TargetSuccessorBudget(t *testing.T) {
	f := targetStream(t, "successor")
	cursor := &pb.MigrationV4Cursor{RawKey: []byte("a"), OriginalTs: 9}
	events := &pb.MigrationV4Events{}
	eventDigest := sha256.Sum256(canonical(t, events))
	first := canonical(t, &pb.MigrationV4Page{
		HeaderDigest: f.digest[:], Sequence: 1, NextCursor: cursor,
		EventDigest: eventDigest[:], OrderedEvents: events,
	})
	terminal := canonical(t, &pb.MigrationV4Page{
		HeaderDigest: f.digest[:], Sequence: 2, PriorCursor: cursor, Terminal: true,
		EventDigest: eventDigest[:], OrderedEvents: events,
	})
	require.Less(t, len(first), len(terminal))
	f.authority.SourcePageEvidence = func(_ context.Context, _ [32]byte, sequence uint64, _ store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
		if sequence == 1 {
			return store.MigrationV4PageEvidence{
				Digest: sha256.Sum256(first), Skipped: []*v4.Cursor{{RawKey: cursor.RawKey, OriginalTS: cursor.OriginalTs}},
			}, nil
		}
		return store.MigrationV4PageEvidence{Digest: sha256.Sum256(terminal)}, nil
	}
	for _, tc := range []struct {
		name  string
		bytes int
	}{
		{"one byte short", len(terminal) - 1},
		{"exact fit", len(terminal)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			st, ok := db.(targetStore)
			require.True(t, ok)
			authority := f.authority
			authority.PageProfile = func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
				return store.MigrationV4PageLimits{Rows: 1, ScanRows: 1, KeyBytes: 1, Bytes: tc.bytes}, nil
			}
			stage := func(index uint64, raw []byte) error {
				return st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
					tr, err := store.OpenMigrationV4Transfer(ctx, st, 3, f.header, store.MigrationV4PageLimits{}, authority)
					if err != nil {
						return err
					}
					if raw == nil {
						_, err = tr.StageHeader()
					} else {
						_, err = tr.StagePage(raw, sha256.Sum256(raw))
					}
					return err
				})
			}
			require.NoError(t, stage(1, nil))
			err := stage(2, first)
			if tc.bytes < len(terminal) {
				require.ErrorIs(t, err, store.ErrInvalidExportBudget)
				return
			}
			require.NoError(t, err)
			require.NoError(t, stage(3, terminal))
		})
	}
}

func TestV4TargetHeader(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			open := func() targetStore {
				var db store.MVCCStore
				if backend == "memory" {
					db = store.NewMVCCStore()
				} else {
					var err error
					db, err = store.NewPebbleStore(dir)
					require.NoError(t, err)
				}
				st, ok := db.(targetStore)
				require.True(t, ok)
				return st
			}
			st := open()
			defer func() { require.NoError(t, st.Close()) }()
			exerciseTarget(t, &st, func() {
				if backend == "pebble" {
					require.NoError(t, st.Close())
					st = open()
				}
			})
		})
	}
}

func exerciseTarget(t *testing.T, db *targetStore, restart func()) {
	t.Helper()
	f := targetStream(t, "first")
	apply := func(index uint64, fixture targetFixture, action func(*store.MigrationV4Transfer) error) error {
		return (*db).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
			tr, err := store.OpenMigrationV4Transfer(ctx, *db, 3, fixture.header, store.MigrationV4PageLimits{}, fixture.authority)
			if err != nil {
				return err
			}
			return action(tr)
		})
	}
	header := func(tr *store.MigrationV4Transfer) error {
		digest, err := tr.StageHeader()
		if err == nil {
			require.Equal(t, f.digest, digest)
		}
		return err
	}
	page := func(tr *store.MigrationV4Transfer) error {
		_, err := tr.StagePage(f.page, sha256.Sum256(f.page))
		return err
	}
	abort := errors.New("abort before commit")
	emptyDigest := sha256.Sum256(nil)
	minBytes := len(canonical(t, &pb.MigrationV4Page{
		HeaderDigest: f.digest[:], Sequence: 1, Terminal: true,
		EventDigest: emptyDigest[:], OrderedEvents: &pb.MigrationV4Events{},
	}))
	boundary := f
	byteLimit := minBytes - 1
	boundary.authority.PageProfile = func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
		return store.MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: byteLimit}, nil
	}
	require.ErrorIs(t, apply(1, boundary, header), store.ErrInvalidExportBudget)
	byteLimit = minBytes
	require.ErrorIs(t, apply(1, boundary, func(tr *store.MigrationV4Transfer) error {
		require.NoError(t, header(tr))
		return abort
	}), abort)
	headerThenPage := func(tr *store.MigrationV4Transfer) error {
		require.NoError(t, header(tr))
		return page(tr)
	}
	require.ErrorIs(t, apply(1, f, headerThenPage), store.ErrKeyNotFound)
	require.ErrorIs(t, apply(1, f, page), store.ErrKeyNotFound)
	var escaped *store.MigrationV4Transfer
	require.NoError(t, apply(1, f, func(tr *store.MigrationV4Transfer) error {
		escaped = tr
		return header(tr)
	}))
	require.ErrorIs(t, header(escaped), store.ErrRaftControlScopeRequired)
	restart()
	require.Error(t, apply(2, targetStream(t, "changed"), header))
	changed := f
	changed.authority.PageProfile = func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
		return store.MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 2048}, nil
	}
	require.Error(t, apply(2, changed, header))
	for _, key := range []string{"migration-v4-budget", "migration-v4/index", "migration-v4-index/page"} {
		err := (*db).ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
			return (*db).StageRaftControlMetadata(ctx, []byte(key), []byte("replacement"))
		})
		require.ErrorIs(t, err, store.ErrRaftControlScopeRequired)
	}
	require.NoError(t, apply(2, f, headerThenPage))
	require.NoError(t, apply(3, f, page))
	require.NoError(t, apply(4, f, header))
	restart()
	require.NoError(t, apply(5, f, func(tr *store.MigrationV4Transfer) error { return tr.StageSeal(f.seal) }))
	require.NoError(t, apply(6, f, page))
	_, err := (*db).GetAt(t.Context(), []byte("b"), 9)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
