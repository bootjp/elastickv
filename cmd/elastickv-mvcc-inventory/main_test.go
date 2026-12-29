package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestInventoryFailureOutput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "private-artifact-name")
	var out bytes.Buffer
	require.Equal(t, 2, run(t.Context(), nil, &out))
	out.Reset()
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", target}, &out))
	var report struct {
		Version  int      `json:"version"`
		Blockers []string `json:"blockers"`
		External []string `json:"external_checks"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &report))
	require.Equal(t, 1, report.Version)
	require.NotEmpty(t, report.Blockers)
	require.NotEmpty(t, report.External)
	require.NotContains(t, out.String(), target)
	require.NoDirExists(t, target)
	require.NoError(t, os.Mkdir(target, 0o700))
	out.Reset()
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", target}, &out))
	entries, err := os.ReadDir(target)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestInventorySuccessOutput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	st, err := store.NewPebbleStore(filepath.Join(dir, clusterbootstrap.BootstrapOfflineDataPath))
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st).SetDurableAppliedIndex(1))
	require.NoError(t, st.Close())
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)})
	require.NoError(t, err)
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, "wal"), nil)
	require.NoError(t, err)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(7), Commit: proto.Uint64(1)}, []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(1), Type: raftpb.EntryConfChange.Enum(), Data: change},
	}))
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.Equal(t, 0, run(t.Context(), []string{"--raft-data-dir", dir}, &out))
	var report clusterbootstrap.MVCCInventory
	require.NoError(t, json.Unmarshal(out.Bytes(), &report))
	require.Equal(t, 1, report.Version)
	require.Equal(t, "stopped_local_copy", report.Scope)
	require.Empty(t, report.Blockers)
	require.NotEmpty(t, report.ExternalChecks)
	require.NotNil(t, report.Files)
	require.True(t, report.Files.Declared)
	require.NotNil(t, report.WAL)
	require.Equal(t, uint64(1), report.WAL.Commit)
	require.Equal(t, []string{"7"}, report.WAL.Voters)
	require.NotNil(t, report.FSM)
	require.Equal(t, report.WAL.Commit, report.FSM.AppliedIndex)
	require.NotNil(t, report.FSM.History)
}
