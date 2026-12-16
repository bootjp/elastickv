package main

import (
	"bytes"
	"go/format"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRaftWALEntryCounterMatchesEngine(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../../internal/raftengine/etcd/wal_store.go", nil, 0)
	require.NoError(t, err)
	require.NoError(t, patchRaftWALEntrySaveCounter(file))
}

func TestRaftWALEntryCounterFollowsSnapshotPersistence(t *testing.T) {
	const source = `package etcd
func persistReadyToWAL(persist Storage, rd Ready) error {
 if rd.Snapshot != nil { if err := persist.SaveSnap(rd.Snapshot); err != nil { return err } }
 return persistReadySuffix(persist, rd, nil)
}
func persistReadySuffix(persist Storage, rd Ready, routes []Route) error {
 if rd.HardState != nil || len(rd.Entries) > 0 {
  if err := persist.Save(rd.HardState, rd.Entries); err != nil { return err }
 }
 return nil
}`
	file, err := parser.ParseFile(token.NewFileSet(), "wal.go", source, 0)
	require.NoError(t, err)
	require.NoError(t, patchRaftWALEntrySaveCounter(file))
	var output bytes.Buffer
	require.NoError(t, format.Node(&output, token.NewFileSet(), file))
	body := output.String()
	count := strings.Index(body, "benchmeter.Count(")
	require.Greater(t, count, strings.Index(body, "persist.SaveSnap("))
	require.Less(t, count, strings.Index(body, "persist.Save("))
	require.Equal(t, 1, strings.Count(body, "raft_wal_entry_save_attempts"))
	require.Contains(t, body, "if len(rd.Entries) > 0 {")
	changed, err := parser.ParseFile(token.NewFileSet(), "wal.go", strings.ReplaceAll(source, "rd.HardState, rd.Entries", "rd.HardState, otherEntries"), 0)
	require.NoError(t, err)
	require.Error(t, patchRaftWALEntrySaveCounter(changed))
}
