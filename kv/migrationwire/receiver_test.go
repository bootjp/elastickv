package migrationwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPreparedBracketResume(t *testing.T) {
	fixture := targetStream(t, "protected-transfer")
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
	prepared := kv.PreparedBracket{Group: 3, Header: fixture.header, SealDigest: sha256.Sum256(fixture.seal), Authority: fixture.authority, Capacity: store.GenerationCapacity{Rows: 1, Bytes: 1024}}
	var header pb.MigrationV4AuthenticatedHeader
	var page pb.MigrationV4Page
	var seal pb.MigrationV4Seal
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.header, &header))
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.page, &page))
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.seal, &seal))
	apply := func(index uint64, op proto.Message) (proto.Message, error) {
		var ack proto.Message
		err := st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
			var err error
			ack, err = prepared.Stage(ctx, st, op)
			return err
		})
		return ack, err
	}
	_, err := prepared.Stage(t.Context(), st, &header)
	require.ErrorIs(t, err, store.ErrRaftControlScopeRequired)
	_, err = apply(1, &page)
	require.Error(t, err)
	prepared.Capacity.Bytes = 1 << 40
	_, err = apply(1, &header)
	require.ErrorIs(t, err, store.ErrInvalidExportBudget)
	prepared.Capacity.Bytes = 1024
	_, err = apply(1, &page)
	require.Error(t, err)
	_, err = apply(1, &header)
	require.NoError(t, err)
	_, err = apply(2, &seal)
	require.Error(t, err)
	first, err := apply(2, &page)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	st = open()
	_, err = apply(3, &header)
	require.NoError(t, err)
	prepared.Capacity.Rows++
	_, err = apply(4, &header)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	_, err = apply(4, &page)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	_, err = apply(4, &seal)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.Capacity.Rows--
	replay, err := apply(4, &page)
	require.NoError(t, err)
	require.True(t, proto.Equal(first, replay))
	changed := proto.CloneOf(&header)
	changed.AuthorityProof = bytes.Repeat([]byte{1}, 8)
	_, err = apply(5, changed)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.SealDigest[0]++
	_, err = apply(5, &seal)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.SealDigest[0]--
	_, err = apply(5, &seal)
	require.NoError(t, err)
	_, err = apply(6, &seal)
	require.NoError(t, err)
	_, err = st.GetAt(t.Context(), []byte("b"), 9)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
