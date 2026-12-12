package server

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.uber.org/zap"
)

func buildServerWALFixtureBinary(t *testing.T) string {
	t.Helper()
	child := filepath.Join(t.TempDir(), "etcd.test")
	build := exec.CommandContext(t.Context(), "go", "test", "-c", "-o", child, "../raftengine/etcd")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	return child
}

func TestServerRestartsAfterMVCCOrdinaryWALInterruption(t *testing.T) {
	child := buildServerWALFixtureBinary(t)
	for _, phase := range []string{"later-torn", "synced"} {
		t.Run(phase, func(t *testing.T) {
			smallRestartWAL(t)
			root, group := provisionServerTestGroup(t, func(*clusterbootstrap.GroupRuntime, net.Listener) {})
			dir := noderuntime.GroupDataDir(root, "n1", group.ID, false)
			cmd := exec.CommandContext(t.Context(), child, "-test.run=^TestServerOrdinaryWALInterruptionChild$")
			cmd.Env = append(os.Environ(), "ELASTICKV_TEST_SERVER_ORDINARY_DIR="+dir, "ELASTICKV_TEST_SERVER_ORDINARY_PHASE="+phase,
				"ELASTICKV_TEST_SERVER_PROVISION="+os.Getenv(mvccRecoveryProvisionDirEnv))
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.NoDirExists(t, filepath.Join(dir, ".mvcc-received-wal"))
			require.NoFileExists(t, filepath.Join(dir, "fsm.db", atomicdir.SnapshotGenerationFile))
			prepare := filepath.Join(dir, "mvcc-wal.prepare")
			raw, err := os.ReadFile(prepare)
			require.NoError(t, err)
			var pending struct{ After struct{ Commit uint64 } }
			require.NoError(t, json.Unmarshal(raw, &pending))
			require.Positive(t, pending.After.Commit)

			groups := []noderuntime.GroupSpec{group}
			cfg := noderuntime.BootstrapConfig{}
			opens, err := prepareReceivedGroups("n1", root, groups, false, false, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, opens.close()) })
			require.NoFileExists(t, prepare)
			require.Equal(t, pending.After.Commit, opens.native(group.ID).CommitIndex())
			factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
			require.NoError(t, err)
			runtimes, _, err := buildShardGroups(opens, "n1", root, groups, false, false, cfg,
				factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
			require.NoError(t, err)
			require.Len(t, runtimes, 1)
			t.Cleanup(runtimes[0].Close)
			for ts, want := range map[uint64]string{2: "first", 3: "second"} {
				value, err := runtimes[0].Store.GetAt(t.Context(), []byte("key"), ts)
				require.NoError(t, err)
				require.Equal(t, want, string(value))
			}
		})
	}
}

func TestServerRestartsAfterMVCCSnapshotFSMExchange(t *testing.T) {
	child := buildServerWALFixtureBinary(t)
	for _, phase := range []string{"after", "before", "invalid-stage"} {
		t.Run(phase, func(t *testing.T) { checkServerSnapshotExchange(t, child, phase) })
	}
}

func checkServerSnapshotExchange(t *testing.T, child, phase string) {
	t.Helper()
	smallRestartWAL(t)
	root, group := provisionServerTestGroup(t, func(runtime *clusterbootstrap.GroupRuntime, _ net.Listener) {
		require.NoError(t, runtime.Store.PutAt(t.Context(), []byte("key"), []byte("before"), 1, 0))
	})
	dir := noderuntime.GroupDataDir(root, "n1", group.ID, false)
	cmd := exec.CommandContext(t.Context(), child, "-test.run=^TestServerSnapshotExchangeCrashChild$")
	provisionDir := os.Getenv(mvccRecoveryProvisionDirEnv)
	cmd.Env = append(os.Environ(), "TMPDIR="+t.TempDir(), "ELASTICKV_TEST_SNAPSHOT_POWER_CUT=", "ELASTICKV_TEST_SERVER_EXCHANGE_DIR="+dir, "ELASTICKV_TEST_SERVER_EXCHANGE_PHASE="+phase,
		"ELASTICKV_TEST_SERVER_PROVISION="+provisionDir, "ELASTICKV_TEST_SERVER_ADDRESS="+group.Address)
	output, err := cmd.CombinedOutput()
	var killed *exec.ExitError
	require.ErrorAs(t, err, &killed, "%s", output)
	require.Equal(t, syscall.SIGKILL, requireRestartType[syscall.WaitStatus](t, killed.Sys()).Signal(), "%s", output)

	read := func(path string) []byte {
		t.Helper()
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		return raw
	}
	var provision struct{ Receipt json.RawMessage }
	require.NoError(t, json.Unmarshal(read(filepath.Join(provisionDir, "group-7.json")), &provision))
	receiptPath := filepath.Join(dir, "mvcc-wal.commit")
	require.Equal(t, []byte(provision.Receipt), read(receiptPath))
	var receipt struct{ Boundary struct{ Commit uint64 } }
	require.NoError(t, json.Unmarshal(provision.Receipt, &receipt))
	previous := receipt.Boundary.Commit
	stage := filepath.Join(dir, ".mvcc-received-wal")
	snapshot, commit := readServerWALCut(t, stage)
	require.Greater(t, snapshot, previous)
	require.Equal(t, snapshot+1, commit)
	_, canonical := readServerWALCut(t, filepath.Join(dir, "wal"))
	require.Equal(t, previous, canonical)
	wantApplied, wantValue := commit, "committed-tail"
	if phase == "before" {
		wantApplied, wantValue = previous, "before"
	}
	lock, err := store.AcquirePebbleLifecycle(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	require.NoError(t, lock.InspectRecovery(func(st store.MVCCStore) error {
		have, present, err := requireRestartType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
		require.True(t, present)
		require.Equal(t, wantApplied, have)
		return err
	}))
	require.NoError(t, lock.Close())
	groups := []noderuntime.GroupSpec{group}
	if phase == "invalid-stage" {
		t.Setenv(mvccRecoveryProvisionDirEnv, "")
		opens, err := prepareReceivedGroups("n1", root, groups, false, false, noderuntime.BootstrapConfig{})
		require.ErrorContains(t, err, "requires an introduced MVCC recovery provision")
		require.Nil(t, opens)
		require.Equal(t, []byte(provision.Receipt), read(receiptPath))
		t.Setenv(mvccRecoveryProvisionDirEnv, provisionDir)
		replaceServerSnapshotTail(t, stage)
		stagedIndex, stagedCommit := readServerWALCut(t, stage)
		require.Equal(t, snapshot, stagedIndex)
		require.Equal(t, commit, stagedCommit)
		opens, err = prepareReceivedGroups("n1", root, groups, false, false, noderuntime.BootstrapConfig{})
		require.ErrorContains(t, err, "selected FSM has no authenticated WAL generation")
		require.Nil(t, opens)
		require.Equal(t, []byte(provision.Receipt), read(receiptPath))
		require.DirExists(t, stage)
		return
	}
	for restart := range 2 {
		opens, err := prepareReceivedGroups("n1", root, groups, false, false, noderuntime.BootstrapConfig{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, opens.close()) })
		selected := opens.native(group.ID)
		if phase != "before" {
			require.Equal(t, snapshot, selected.SnapshotIndex())
		}
		if restart == 0 {
			require.Equal(t, wantApplied, selected.CommitIndex())
			require.DirExists(t, stage)
		}
		factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
		require.NoError(t, err)
		runtimes, _, err := buildShardGroups(opens, "n1", root, groups, false, false, noderuntime.BootstrapConfig{},
			factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		t.Cleanup(runtimes[0].Close)
		value, err := runtimes[0].Store.GetAt(t.Context(), []byte("key"), 3)
		require.NoError(t, err)
		require.Equal(t, wantValue, string(value))
		runtimes[0].Close()
		require.NoError(t, opens.close())
		require.NoDirExists(t, stage)
	}
}

func readServerWALCut(t *testing.T, path string) (uint64, uint64) {
	t.Helper()
	markers, err := wal.ValidSnapshotEntries(zap.NewNop(), path)
	require.NoError(t, err)
	require.NotEmpty(t, markers)
	selected := markers[len(markers)-1]
	w, err := wal.OpenForRead(zap.NewNop(), path, selected)
	require.NoError(t, err)
	// ReadAll closes the read-only WAL descriptors.
	_, hard, _, err := w.ReadAll()
	require.NoError(t, err)
	return selected.GetIndex(), hard.GetCommit()
}

// Retain a readable WAL with the same snapshot and commit indices. Only the
// authenticated boundary distinguishes it from the accepted candidate.
func replaceServerSnapshotTail(t *testing.T, stage string) {
	t.Helper()
	logger := zap.NewNop()
	markers, err := wal.ValidSnapshotEntries(logger, stage)
	require.NoError(t, err)
	require.NotEmpty(t, markers)
	w, err := wal.Open(logger, stage, markers[len(markers)-1])
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	_, hard, entries, err := w.ReadAll()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	data := entries[0].GetData()
	require.Contains(t, string(data), "committed-tail")
	entries[0].Data = bytes.Replace(data, []byte("committed-tail"), []byte("different-tail"), 1)
	require.NoError(t, w.Save(hard, entries))
	require.NoError(t, w.Sync())
}

func TestServerRestartsLearnerAfterFirstMVCCSnapshot(t *testing.T) {
	child := buildServerWALFixtureBinary(t)
	smallRestartWAL(t)
	root, provision, trustDir := t.TempDir(), t.TempDir(), t.TempDir()
	group := noderuntime.GroupSpec{ID: 7, Address: "127.0.0.1:7002"}
	dir := noderuntime.GroupDataDir(root, "n2", group.ID, false)
	local, voter := raftengine.DeriveNodeID("n2"), raftengine.DeriveNodeID("n1")
	request := raftengine.LearnerSnapshotRequest{Group: group.ID, Peer: local, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	enrollment := mvccLearnerEnrollment{Request: request, Voters: []uint64{voter},
		Activation: raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}}}
	require.NoError(t, provisionMVCCLearnerEnrollment(dir, provision, "n2", "", "", enrollment))
	cmd := exec.CommandContext(t.Context(), child, "-test.run=^TestServerFirstLearnerSnapshotChild$")
	cmd.Env = append(os.Environ(), "ELASTICKV_TEST_SERVER_LEARNER_DIR="+dir, "ELASTICKV_TEST_SERVER_PROVISION="+provision)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.FileExists(t, filepath.Join(dir, "fsm.db", atomicdir.SnapshotGenerationFile))
	index, commit := readServerWALCut(t, filepath.Join(dir, "wal"))
	require.Positive(t, index)
	require.Equal(t, index, commit)

	voterKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	localKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	writeMVCCActivationTestJSON(t, trustDir, "group-7.trust.json", mvccActivationTrust{Group: group.ID, Lineage: request.Lineage,
		Members: map[uint64][]byte{voter: voterKey[ed25519.SeedSize:], local: localKey[ed25519.SeedSize:]}})
	key, err := x509.MarshalPKCS8PrivateKey(localKey)
	require.NoError(t, err)
	multiEnablementPEM(t, filepath.Join(trustDir, "group-7.pem"), "PRIVATE KEY", key)
	t.Setenv(mvccRaftPeerAuthEnv, "1")
	t.Setenv(mvccActivationDirEnv, trustDir)
	t.Setenv(mvccLearnerSigningDirEnv, trustDir)
	t.Setenv(mvccRecoveryProvisionDirEnv, provision)
	cfg := noderuntime.BootstrapConfig{JoinAsLearner: true, JoinServers: []raftengine.Server{
		{ID: "n1", Address: "127.0.0.1:7001", Suffrage: "voter"}, {ID: "n2", Address: group.Address, Suffrage: "learner"},
	}}
	groups := []noderuntime.GroupSpec{group}
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	runtimes, _, err := buildShardGroups(nil, "n2", root, groups, false, false, cfg,
		factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
	require.NoError(t, err)
	require.Len(t, runtimes, 1)
	t.Cleanup(runtimes[0].Close)
	require.Equal(t, commit, runtimes[0].Engine.Status().AppliedIndex)
	value, err := runtimes[0].Store.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	require.Equal(t, "received", string(value))
	proof, ready, err := requireRestartType[mvccLearnerInstallReader](t, runtimes[0].Engine).PendingMVCCLearnerInstall(t.Context())
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, request, proof.Request)
	require.Equal(t, index, proof.Index)

	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, runtimes[0].Store).SetDurableAppliedIndex(commit+1))
	runtimes[0].Close()
	// A readable WAL with the right identity still needs its independent
	// receipt. Restoring the receipt also restores the applied-index check.
	receipt := filepath.Join(dir, "mvcc-wal.commit")
	require.NoError(t, os.Rename(receipt, receipt+".saved"))
	_, err = prepareReceivedGroups("n2", root, groups, false, false, cfg)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoFileExists(t, receipt)
	require.NoError(t, os.Rename(receipt+".saved", receipt))
	_, err = prepareReceivedGroups("n2", root, groups, false, false, cfg)
	require.ErrorContains(t, err, "exceeds recovered commit")
}
