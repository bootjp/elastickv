package migrationwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestGenerationReaderSwitch(t *testing.T) {
	ctx := t.Context()
	f := targetStream(t, "reader-generation")
	f.authority.Projection.SelectKey = func(key []byte) (bool, error) { return bytes.HasPrefix(key, []byte("b")), nil }
	db, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	st, ok := db.(targetStore)
	require.True(t, ok)
	key := []byte("b")
	require.NoError(t, st.PutAt(ctx, key, []byte("old"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("ba"), []byte("hidden"), 11, 0))
	var escaped store.GenerationReader
	apply := func(index uint64, fn func(*store.MigrationV4Transfer) error) {
		t.Helper()
		require.NoError(t, st.ApplyRaftEntry(ctx, index, func(ctx context.Context) error {
			tr, err := store.OpenMigrationV4Transfer(ctx, st, 3, f.header, store.MigrationV4PageLimits{}, f.authority)
			if err != nil {
				return err
			}
			return fn(tr)
		}))
	}
	apply(1, func(tr *store.MigrationV4Transfer) error {
		_, err := tr.StageHeader()
		require.NoError(t, err)
		return tr.ReserveGeneration(store.GenerationCapacity{Rows: 1, Bytes: 1024})
	})
	apply(2, func(tr *store.MigrationV4Transfer) error {
		_, err := tr.StagePage(f.page, sha256.Sum256(f.page))
		return err
	})
	apply(3, func(tr *store.MigrationV4Transfer) error { return tr.StageSeal(f.seal) })
	require.NoError(t, st.PutAt(ctx, []byte("bb"), []byte("live"), 12, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("replacement"), 13, 15))
	require.NoError(t, st.DeleteAt(ctx, key, 16))
	apply(4, func(tr *store.MigrationV4Transfer) error {
		g, err := tr.OpenGeneration(f.digest, sha256.Sum256(f.seal))
		require.NoError(t, err)
		_, err = g.BindOwner()
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
		_, err = g.Reader()
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
		return nil
	})
	writer, ok := st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	state := readerOwner("reader-generation", 11)
	require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, state, 5))
	apply(6, func(tr *store.MigrationV4Transfer) error {
		g, err := tr.OpenGeneration(f.digest, sha256.Sum256(f.seal))
		require.NoError(t, err)
		r, err := g.Reader()
		require.NoError(t, err)
		escaped = r
		_, err = r.ScanAt(key, nil, 1, 12, false)
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
		_, err = r.GetAt([]byte("c"), 12)
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
		for ts, want := range map[uint64]string{9: "value", 10: "value", 12: "value", 13: "replacement", 14: "replacement"} {
			v, err := r.GetAt(key, ts)
			require.NoError(t, err)
			require.Equal(t, want, string(v.Value))
		}
		for _, ts := range []uint64{15, 16} {
			_, err := r.GetAt(key, ts)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			head, err := r.HeadAt(key, ts)
			require.NoError(t, err)
			require.Equal(t, ts == 16, head.Tombstone)
			require.Equal(t, map[uint64]uint64{15: 13, 16: 16}[ts], head.TS)
		}
		for _, reverse := range []bool{false, true} {
			rows, err := r.ScanAt(key, []byte("c"), 1, 12, reverse)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, map[bool]string{true: "bb", false: "b"}[reverse], string(rows[0].Key))
			rows, err = r.ScanAt(key, []byte("c"), 5, 13, reverse)
			require.NoError(t, err)
			require.Len(t, rows, 2)
			rows, err = r.ScanAt(key, []byte("c"), 1, 16, reverse)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "bb", string(rows[0].Key))
		}
		return nil
	})
	_, err = escaped.GetAt(key, 12)
	require.ErrorIs(t, err, store.ErrRaftControlScopeRequired)
	apply(9, func(tr *store.MigrationV4Transfer) error {
		g, err := tr.OpenGeneration(f.digest, sha256.Sum256(f.seal))
		require.NoError(t, err)
		bound, err := g.BindOwner()
		require.NoError(t, err)
		v, err := st.GetAt(bound, key, 12)
		require.NoError(t, err)
		require.Equal(t, "value", string(v))
		rows, err := st.ScanAt(bound, key, []byte("c"), 5, 12)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "value", string(rows[0].Value))
		head, err := store.RaftEntryLatestRecord(bound, key)
		require.NoError(t, err)
		require.True(t, head.Tombstone)
		require.Equal(t, uint64(16), head.TS)
		_, err = store.RaftEntryLatestRecord(bound, []byte("ba"))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		_, exists, err := st.LatestCommitTS(bound, []byte("ba"))
		require.NoError(t, err)
		require.False(t, exists)
		m := &store.KVPairMutation{Key: []byte("ba"), Value: []byte("fresh"), RequireAbsent: true}
		fenced, ok := st.(interface {
			ApplyMutationsRaftAtFenced(context.Context, []*store.KVPairMutation, [][]byte, uint64, uint64, uint64) error
		})
		require.True(t, ok)
		require.NoError(t, fenced.ApplyMutationsRaftAtFenced(bound, []*store.KVPairMutation{m}, nil, 17, 18, 9))
		head, err = store.RaftEntryLatestRecord(bound, m.Key)
		require.NoError(t, err)
		require.Equal(t, uint64(18), head.TS)
		v, err = st.GetAt(bound, m.Key, 18)
		require.NoError(t, err)
		require.Equal(t, m.Value, v)
		return nil
	})
	state.JobID++
	state.CatalogVersion++
	state.Role = store.MigrationNonOwner
	state.OwnerGroupID = 2
	require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, state, 10))
	apply(11, func(tr *store.MigrationV4Transfer) error {
		g, err := tr.OpenGeneration(f.digest, sha256.Sum256(f.seal))
		require.NoError(t, err)
		_, err = g.BindOwner()
		require.ErrorIs(t, err, store.ErrMigrationOwnership)
		return nil
	})
}

func readerOwner(generation string, floor uint64) store.MigrationOwnershipState {
	return store.MigrationOwnershipState{
		JobID: 1, LocalGroupID: 3, OwnerGroupID: 3, RouteID: 4, CatalogVersion: 10, ConfigurationIndex: 7,
		Role: store.MigrationOwner, Generation: generation, RouteStart: []byte("b"), RouteEnd: []byte("c"),
		MinWriteTSExclusive: floor, WriteFloorKnown: true, DescriptorHash: make([]byte, 32),
	}
}
