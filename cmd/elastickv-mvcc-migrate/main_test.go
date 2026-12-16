package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestOfflineMigrationCommandConvertsStoppedGroup(t *testing.T) {
	group := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(group, "snap"), 0o700))
	const commit = uint64(3)
	conf := &raftpb.ConfState{Voters: []uint64{1}}
	w, err := wal.Create(zap.NewNop(), filepath.Join(group, "wal"), []byte("legacy WAL metadata"))
	require.NoError(t, err)
	entries := []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(1), Type: raftpb.EntryNormal.Enum(), Data: []byte("a")},
		{Index: proto.Uint64(2), Term: proto.Uint64(1), Type: raftpb.EntryNormal.Enum(), Data: []byte("b")},
		{Index: proto.Uint64(3), Term: proto.Uint64(1), Type: raftpb.EntryNormal.Enum(), Data: []byte("c")},
	}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(commit)}, entries))
	require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(commit), Term: proto.Uint64(1), ConfState: conf}))
	require.NoError(t, w.Close())
	require.NoError(t, snap.New(zap.NewNop(), filepath.Join(group, "snap")).SaveSnap(&raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(commit), Term: proto.Uint64(1), ConfState: conf},
		Data:     []byte("snapshot"),
	}))
	dir := filepath.Join(group, "fsm.db")
	legacy, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, legacy).SetDurableAppliedIndex(commit))
	require.NoError(t, legacy.Close())

	require.NoError(t, run(t.Context(), group))
	migrated, err := store.OpenRequiredMemComparableStore(dir)
	require.NoError(t, err)
	index, present, err := testutil.RequireType[interface{ LastAppliedIndex() (uint64, bool, error) }](t, migrated).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, commit, index)
	require.NoError(t, migrated.Close())
}
