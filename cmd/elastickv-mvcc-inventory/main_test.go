package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"os/exec"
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
	require.Equal(t, 2, run(t.Context(), []string{"--raft-data-dir", target, "--raft-data-dir", dir}, &out))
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
	assertExternalChecks(t, report.External)
	require.NotContains(t, out.String(), target)
	require.NoDirExists(t, target)
	require.NoError(t, os.Mkdir(target, 0o700))
	out.Reset()
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", target}, &out))
	entries, err := os.ReadDir(target)
	require.NoError(t, err)
	require.Empty(t, entries)
}

type failedInventoryWriter struct{}

func (failedInventoryWriter) Write([]byte) (int, error) { return 0, io.ErrShortWrite }

func TestInventorySuccessOutput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	st, err := store.NewPebbleStore(filepath.Join(dir, clusterbootstrap.BootstrapOfflineDataPath))
	require.NoError(t, err)
	const privateKey, privateValue = "inventory-private-key", "inventory-private-value"
	require.NoError(t, st.PutAt(t.Context(), []byte(privateKey), []byte(privateValue), 1, 0))
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st).SetDurableAppliedIndex(2))
	require.NoError(t, st.Close())

	// The last learner is in the WAL but outside the committed configuration.
	const term = 1<<53 + 1
	var entries []*raftpb.Entry
	for i, id := range []uint64{7, 8, 9} {
		kind := raftpb.ConfChangeAddLearnerNode
		if i == 0 {
			kind = raftpb.ConfChangeAddNode
		}
		change, err := proto.Marshal(&raftpb.ConfChange{Type: kind.Enum(), NodeId: proto.Uint64(id)})
		require.NoError(t, err)
		entries = append(entries, &raftpb.Entry{Index: proto.Uint64(uint64(i + 1)), Term: proto.Uint64(term), Type: raftpb.EntryConfChange.Enum(), Data: change})
	}
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, "wal"), nil)
	require.NoError(t, err)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(7), Commit: proto.Uint64(2)}, entries))
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.Equal(t, 0, run(t.Context(), []string{"--raft-data-dir", dir}, &out))
	process := runInventoryProcess(t, 0, "--raft-data-dir", dir)
	require.JSONEq(t, out.String(), string(process))
	require.NotContains(t, string(process), privateKey)
	require.NotContains(t, string(process), privateValue)
	other := filepath.Join(t.TempDir(), "other-group")
	extra := runInventoryProcess(t, 2, "--raft-data-dir", dir, other)
	require.Contains(t, string(extra), "Usage:")
	require.NotContains(t, string(extra), dir)
	require.NotContains(t, string(extra), other)
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", dir}, failedInventoryWriter{}))
	// Decode the wire contract independently of the producer's JSON tags.
	var report struct {
		Version        int      `json:"version"`
		Scope          string   `json:"scope"`
		Blockers       []string `json:"blockers"`
		ExternalChecks []string `json:"external_checks"`
		Files          struct {
			Declared bool `json:"format_marker"`
		} `json:"files"`
		WAL struct {
			BaseDigest         string   `json:"base_sha256"`
			CommittedDigest    string   `json:"committed_sha256"`
			PhysicalDigest     string   `json:"wal_sha256"`
			Term               string   `json:"term"`
			Commit             string   `json:"commit"`
			LastIndex          string   `json:"last_index"`
			SnapshotIndex      string   `json:"snapshot_index"`
			SnapshotTerm       string   `json:"snapshot_term"`
			ConfigurationIndex string   `json:"configuration_index"`
			Voters             []string `json:"voters"`
			Learners           []string `json:"learners"`
		} `json:"raft"`
		FSM struct {
			AppliedIndex string    `json:"applied_index"`
			History      *struct{} `json:"history"`
		} `json:"fsm"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &report))
	require.Equal(t, 1, report.Version)
	require.Equal(t, "stopped_local_copy", report.Scope)
	require.Empty(t, report.Blockers)
	assertExternalChecks(t, report.ExternalChecks)
	require.True(t, report.Files.Declared)
	require.Equal(t, "9007199254740993", report.WAL.Term)
	reference := clusterbootstrap.InspectStoppedMVCC(t.Context(), dir)
	require.NotNil(t, reference.WAL)
	require.Len(t, report.WAL.BaseDigest, 64)
	require.Equal(t, reference.WAL.BaseDigest, report.WAL.BaseDigest)
	require.NotEmpty(t, report.WAL.CommittedDigest)
	require.NotEqual(t, report.WAL.CommittedDigest, report.WAL.PhysicalDigest)
	require.Equal(t, reference.WAL.CommittedDigest, report.WAL.CommittedDigest)
	require.Equal(t, reference.WAL.PhysicalDigest, report.WAL.PhysicalDigest)
	require.Equal(t, "2", report.WAL.Commit)
	require.Equal(t, "3", report.WAL.LastIndex)
	require.Equal(t, "0", report.WAL.SnapshotIndex)
	require.Equal(t, "0", report.WAL.SnapshotTerm)
	require.Equal(t, "2", report.WAL.ConfigurationIndex)
	require.Equal(t, []string{"8"}, report.WAL.Learners)
	require.Equal(t, []string{"7"}, report.WAL.Voters)
	require.Equal(t, report.WAL.Commit, report.FSM.AppliedIndex)
	require.NotNil(t, report.FSM.History)
}

func assertExternalChecks(t *testing.T, checks []string) {
	t.Helper()
	require.ElementsMatch(t, []string{"fleet_and_stopped_replicas", "release_interval", "retained_artifacts", "external_exports", "protection_and_nonce_ledger", "restore_drill"}, checks)
}

const inventoryProcessTestEnv = "ELASTICKV_INVENTORY_PROCESS_TEST"

func TestInventoryCLIProcess(t *testing.T) {
	if os.Getenv(inventoryProcessTestEnv) == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
			}
		}
		t.Fatal("missing process argument separator")
	}
	path := filepath.Join(t.TempDir(), "missing")
	goodJSON := runInventoryProcess(t, 1, "--raft-data-dir", path)
	var report clusterbootstrap.MVCCInventory
	require.NoError(t, json.Unmarshal(goodJSON, &report))
	require.NotEmpty(t, report.Blockers)
	require.NotContains(t, string(goodJSON), path)
	usage := runInventoryProcess(t, 2)
	require.Contains(t, string(usage), "Usage:")
	help := runInventoryProcess(t, 0, "--help")
	require.Contains(t, string(help), "Usage:")
	other := filepath.Join(t.TempDir(), "other-missing")
	duplicate := runInventoryProcess(t, 2, "--raft-data-dir", path, "--raft-data-dir", other)
	require.Contains(t, string(duplicate), "Usage:")
	require.NotContains(t, string(duplicate), path)
	require.NotContains(t, string(duplicate), other)
}

func runInventoryProcess(t *testing.T, want int, args ...string) []byte {
	t.Helper()
	processArgs := append([]string{"-test.run=^TestInventoryCLIProcess$", "--"}, args...)
	cmd := exec.CommandContext(t.Context(), os.Args[0], processArgs...)
	cmd.Env = append(os.Environ(), inventoryProcessTestEnv+"=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.Empty(t, stderr.String())
	if want == 0 {
		require.NoError(t, err)
		return out
	}
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, want, exit.ExitCode())
	return out
}
