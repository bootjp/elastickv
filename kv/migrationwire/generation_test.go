package migrationwire

import (
	"context"
	"crypto/sha256"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4GenerationRetainsHistory(t *testing.T) {
	for _, kind := range []pb.MigrationV4EventKind{pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_DELETE, pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT} {
		t.Run(kind.String(), func(t *testing.T) {
			f := targetStream(t, "next-generation")
			key := []byte("b")
			event := &pb.MigrationV4Event{RawKey: key, OriginalTs: 9, Kind: kind}
			if kind == pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE {
				event.Payload = []byte("new")
				event.ExpireAt = 11
			}
			events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{event}}
			sum := sha256.Sum256(canonical(t, events))
			page := canonical(t, &pb.MigrationV4Page{HeaderDigest: f.digest[:], Sequence: 1, Terminal: true, EventDigest: sum[:], OrderedEvents: events})
			seal := canonical(t, &pb.MigrationV4Seal{HeaderDigest: f.digest[:], TerminalSequence: 1, EventCount: 1, RangeEnd: []byte("z"), StreamDigest: sum[:]})
			f.authority.SourcePageEvidence = func(context.Context, [32]byte, uint64, store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
				return store.MigrationV4PageEvidence{Digest: sha256.Sum256(page)}, nil
			}
			dir := t.TempDir()
			open := func() targetStore {
				db, err := store.NewPebbleStore(dir)
				require.NoError(t, err)
				st, ok := db.(targetStore)
				require.True(t, ok)
				return st
			}
			st := open()
			defer func() { require.NoError(t, st.Close()) }()
			ctx := t.Context()
			require.NoError(t, st.PutAt(ctx, key, []byte("old"), 9, 0))
			stage := func(index uint64, fn func(*store.MigrationV4Transfer) error) {
				require.NoError(t, st.ApplyRaftEntry(ctx, index, func(ctx context.Context) error {
					tr, err := store.OpenMigrationV4Transfer(ctx, st, 3, f.header, store.MigrationV4PageLimits{}, f.authority)
					if err != nil {
						return err
					}
					return fn(tr)
				}))
			}
			stage(1, func(tr *store.MigrationV4Transfer) error { _, err := tr.StageHeader(); return err })
			stage(2, func(tr *store.MigrationV4Transfer) error {
				_, err := tr.StagePage(page, sha256.Sum256(page))
				return err
			})
			stage(3, func(tr *store.MigrationV4Transfer) error {
				_, err := tr.OpenGeneration(f.digest, sha256.Sum256(seal))
				require.Error(t, err)
				require.NotErrorIs(t, err, store.ErrKeyNotFound)
				return tr.StageSeal(seal)
			})
			require.NoError(t, st.Close())
			st = open()
			var escaped *store.MigrationGeneration
			stage(4, func(tr *store.MigrationV4Transfer) error {
				_, err := tr.OpenGeneration(f.digest, [32]byte{1})
				require.ErrorIs(t, err, store.ErrMigrationOwnership)
				_, err = tr.OpenGeneration([32]byte{1}, sha256.Sum256(seal))
				require.ErrorIs(t, err, store.ErrMigrationOwnership)
				view, err := tr.OpenGeneration(f.digest, sha256.Sum256(seal))
				require.NoError(t, err)
				*tr = store.MigrationV4Transfer{}
				escaped = view
				_, err = view.EventAt(key, 7)
				require.ErrorIs(t, err, store.ErrReadTSCompacted)
				_, err = view.VisibleAt(key, 8)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
				_, err = view.VisibleAt([]byte("a"), 9)
				require.ErrorIs(t, err, store.ErrMigrationOwnership)
				got, err := view.EventAt(key, 9)
				require.NoError(t, err)
				require.NotNil(t, got)
				require.Equal(t, v4.EventKind(kind), got.Kind)
				live, err := view.VisibleAt(key, 10)
				if got.Kind == v4.Value {
					require.NoError(t, err)
					require.Equal(t, []byte("new"), live.Value)
					require.Equal(t, uint64(9), live.TS)
				} else {
					require.ErrorIs(t, err, store.ErrKeyNotFound)
				}
				_, err = view.VisibleAt(key, 11)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
				return nil
			})
			_, err := escaped.VisibleAt(key, 9)
			require.ErrorIs(t, err, store.ErrRaftControlScopeRequired)
			old, err := st.GetAt(ctx, key, 9)
			require.NoError(t, err)
			require.Equal(t, []byte("old"), old)
		})
	}
}

func TestMigrationV4GenerationPageBoundary(t *testing.T) {
	f := targetStream(t, "boundary")
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	st, ok := db.(targetStore)
	require.True(t, ok)
	key := []byte("b")
	all := &pb.MigrationV4Events{}
	var pages [][]byte
	var prior *pb.MigrationV4Cursor
	for i, ts := range []uint64{9, 8} {
		e := &pb.MigrationV4Event{RawKey: key, OriginalTs: ts, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte{byte(i)}}
		all.Events = append(all.Events, e)
		events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{e}}
		sum := sha256.Sum256(canonical(t, events))
		page := &pb.MigrationV4Page{HeaderDigest: f.digest[:], Sequence: uint64(i + 1), PriorCursor: prior, Terminal: i == 1, EventDigest: sum[:], OrderedEvents: events}
		if i == 0 {
			prior = &pb.MigrationV4Cursor{RawKey: key, OriginalTs: ts}
			page.NextCursor = prior
		}
		pages = append(pages, canonical(t, page))
	}
	sum := sha256.Sum256(canonical(t, all))
	seal := canonical(t, &pb.MigrationV4Seal{HeaderDigest: f.digest[:], TerminalSequence: 2, EventCount: 2, RangeEnd: []byte("z"), StreamDigest: sum[:]})
	f.authority.SourcePageEvidence = func(_ context.Context, _ [32]byte, seq uint64, _ store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
		return store.MigrationV4PageEvidence{Digest: sha256.Sum256(pages[seq-1])}, nil
	}
	for index := uint64(1); index <= 5; index++ {
		require.NoError(t, st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
			tr, err := store.OpenMigrationV4Transfer(ctx, st, 3, f.header, store.MigrationV4PageLimits{}, f.authority)
			require.NoError(t, err)
			switch index {
			case 1:
				_, err = tr.StageHeader()
				return err
			case 2, 3:
				page := pages[index-2]
				_, err = tr.StagePage(page, sha256.Sum256(page))
				return err
			case 4:
				return tr.StageSeal(seal)
			}
			view, err := tr.OpenGeneration(f.digest, sha256.Sum256(seal))
			require.NoError(t, err)
			for _, ts := range []uint64{8, 9} {
				got, err := view.VisibleAt(key, ts)
				require.NoError(t, err)
				require.Equal(t, ts, got.TS)
			}
			return nil
		}))
	}
}
