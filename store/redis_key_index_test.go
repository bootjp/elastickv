package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedisKeyIndexPreparedBatchAndRestore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir(), WithRedisKeyIndex())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	db, ok := st.(*pebbleStore)
	require.True(t, ok)
	first, ok := db.RedisKeyIndexView()
	require.True(t, ok)
	require.NoError(t, db.ApplyPreparedMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("prepared"), Value: []byte("v")},
	}, nil, 1, 2, nil, 1))
	keys, err := first.Scan(ctx, nil, nil, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("prepared")}, keys)

	snapshot, err := db.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snapshot.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	require.NoError(t, db.Restore(&image))
	_, err = first.Scan(ctx, nil, nil, 10)
	require.ErrorIs(t, err, ErrRedisKeyIndexViewChanged)
	restored, ok := db.RedisKeyIndexView()
	require.True(t, ok)
	keys, err = restored.Scan(ctx, nil, nil, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("prepared")}, keys)
	require.Equal(t, uint64(2), db.LastCommitTS())
}

func TestRedisKeyIndexBackfillRequiresWriterRegistration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	registered := false
	fixture := newRegGateStore(t, &registered, WithRedisKeyIndex())
	db, ok := fixture.mvcc.(*pebbleStore)
	require.True(t, ok)
	view, ok := db.RedisKeyIndexView()
	require.True(t, ok)
	legacy := [][]byte{[]byte("legacy")}
	require.ErrorIs(t, view.Backfill(ctx, legacy), ErrWriterNotRegistered)
	nonce, err := db.nonceFactory.Next()
	require.NoError(t, err)
	require.EqualValues(t, 1, binary.BigEndian.Uint64(nonce[4:]), "refused backfill must not issue a nonce")
	keys, err := view.Scan(ctx, nil, nil, 3)
	require.NoError(t, err)
	require.Empty(t, keys)

	require.NoError(t, db.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("raft"), Value: []byte("v")},
	}, nil, 2, 2, 1))
	keys, err = view.Scan(ctx, nil, nil, 3)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("raft")}, keys)

	registered = true
	require.NoError(t, view.Backfill(ctx, legacy))
	keys, err = view.Scan(ctx, nil, nil, 3)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("legacy"), []byte("raft")}, keys)
}

func TestRedisKeyIndexSurvivesMVCCStartupMigration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := newPebbleStoreInFormat(t.TempDir(), pebbleMemComparableKeys, WithRedisKeyIndex())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	base, ok := db.RedisKeyIndexView()
	require.True(t, ok)
	require.NoError(t, base.Backfill(ctx, [][]byte{[]byte("legacy\x00")}))
	activation := MVCCActivation{Group: 7, Index: 8, Term: 3, ConfigurationIndex: 1,
		Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	require.NoError(t, db.ApplyRaftEntry(ctx, activation.Index, func(ctx context.Context) error {
		return db.StageMVCCActivation(ctx, activation)
	}))
	require.NoError(t, db.CompleteMVCCStartupMigration(ctx, MVCCStartupCut{
		Activation: activation, Commit: activation.Index, WALDigest: [32]byte{3},
	}))
	_, err = base.Scan(ctx, nil, nil, 10)
	require.ErrorIs(t, err, ErrRedisKeyIndexViewChanged)

	current, ok := db.RedisKeyIndexView()
	require.True(t, ok)
	require.NoError(t, db.ApplyPreparedMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("prepared"), Value: []byte("v")},
	}, nil, 1, 2, nil, 9))
	require.NoError(t, current.Backfill(ctx, [][]byte{[]byte("backfill\xff")}))
	keys, err := current.Scan(ctx, nil, nil, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("backfill\xff"), []byte("legacy\x00"), []byte("prepared")}, keys)
}
