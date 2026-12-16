package etcd

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const mvccStartupCrashDir = "ELASTICKV_TEST_MVCC_STARTUP_CRASH_DIR"

// Preserve the FSM capabilities used by snapshot recovery and committed replay.
type mvccStartupCrashStateMachine interface {
	raftengine.StateMachine
	raftengine.AppliedIndexReader
	raftengine.AppliedIndexWriter
	raftengine.ApplyEntryIdentityAware
	raftengine.ApplyNativeConfigurationAware
	raftengine.LearnerSnapshotConfigurationAware
	raftengine.NamespaceConfigurationAware
	raftengine.StartupSyncer
	raftengine.StartupRecoveryCompleter
	raftengine.VolatileEntryClassifier
	RequiresPreCampaignRecovery() bool
	MVCCActivationConfigured() bool
	BeginMVCCStartupReplay(raftengine.AppliedEntryIdentity) (func() error, error)
	MVCCStartupReplayActive() bool
	RestoreSnapshotHeader(io.Reader) error
}

type mvccStartupCrashFSM struct {
	mvccStartupCrashStateMachine
	published chan<- uint64
	stop      <-chan struct{}
}

func (f mvccStartupCrashFSM) CompleteRaftStartupRecovery(ctx context.Context, index uint64) (bool, error) {
	changed, err := f.mvccStartupCrashStateMachine.CompleteRaftStartupRecovery(ctx, index)
	if changed && err == nil {
		// The exchange has reopened and verified the canonical FSM. The
		// engine cannot publish its staged peers until this call returns.
		f.published <- index
		<-f.stop
	}
	return changed, errors.WithStack(err)
}

func TestMVCCStartupRecoversAfterCrashBeforePeerPublication(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	if dir := os.Getenv(mvccStartupCrashDir); dir != "" {
		crashMVCCStartupBeforePeerPublication(t, dir)
		return
	}

	dir := t.TempDir()
	_, activation, receipt := seedMVCCStartupReplay(t, dir, false, true)
	fixture := mvccStartupFixture{Activation: activation, Receipt: receipt}
	body, err := json.Marshal(fixture)
	require.NoError(t, err)
	require.NoError(t, writeAndSyncFile(filepath.Join(dir, "test-startup-receipt.json"), body))

	peerPath := peersFilePath(dir)
	expectedPeers, err := readPersistedPeersFile(peerPath)
	require.NoError(t, err)
	require.Len(t, expectedPeers.Peers, 2)
	require.Greater(t, expectedPeers.Index, activation.Index)
	oldPeers := persistedPeers{Index: receipt.Boundary.SnapshotIndex, Peers: expectedPeers.Peers[:1]}
	require.Equal(t, uint64(1), oldPeers.Peers[0].NodeID)
	require.NoError(t, writePersistedPeersFile(peerPath, oldPeers))
	oldPeerBytes, err := os.ReadFile(peerPath)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMVCCStartupRecoversAfterCrashBeforePeerPublication$")
	cmd.Env = append(os.Environ(), mvccStartupCrashDir+"="+dir)
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "%s", out)
	var stopped *exec.ExitError
	require.ErrorAs(t, err, &stopped, "%s", out)
	require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, stopped.Sys()).Signal(), "%s", out)

	peersAtCrash, err := os.ReadFile(peerPath)
	require.NoError(t, err)
	require.Equal(t, oldPeerBytes, peersAtCrash, "peer inventory advanced before the crash")
	checkMVCCStartupPeerPublicationRestart(t, dir, fixture, expectedPeers)
}

func crashMVCCStartupBeforePeerPublication(t *testing.T, dir string) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(dir, "test-startup-receipt.json"))
	require.NoError(t, err)
	var fixture mvccStartupFixture
	require.NoError(t, json.Unmarshal(body, &fixture))
	st, clock, cfg := openMVCCStartupCrashFixture(t, dir, fixture)
	fsmDir := filepath.Join(dir, "fsm.db")
	require.NoFileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	published := make(chan uint64, 1)
	release := make(chan struct{})
	cfg.StateMachine = mvccStartupCrashFSM{
		mvccStartupCrashStateMachine: testutil.RequireType[mvccStartupCrashStateMachine](t, cfg.StateMachine),
		published:                    published,
		stop:                         release,
	}
	done := make(chan error, 1)
	exited := make(chan struct{})
	defer func() {
		cancel()
		close(release)
		<-exited
	}()
	go func() {
		defer close(exited)
		node, err := Open(ctx, cfg)
		if node != nil {
			err = errors.Join(err, node.Close())
		}
		done <- err
	}()
	select {
	case index := <-published:
		require.Equal(t, fixture.Receipt.Boundary.Commit, index)
	case err := <-done:
		t.Fatalf("Open returned before the crash point: %v", err)
	case <-ctx.Done():
		t.Fatal("startup did not reach the crash point")
	}
	assertStartupIngressClosed(t, cfg.Transport)
	checkPublishedMVCCStartupReplay(t, st, fsmDir, clock)
	checkMVCCStartupCrashCut(t, dir, st, fixture)
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
}

func openMVCCStartupCrashFixture(t *testing.T, dir string, fixture mvccStartupFixture) (store.MVCCStore, *kv.HLC, OpenConfig) {
	t.Helper()
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	clock := kv.NewHLC()
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	verify := kv.WithAuthenticatedMVCCStartup(func(ctx context.Context, a store.MVCCActivation, index uint64) ([32]byte, error) {
		if _, err := transport.Send(ctx, nil); status.Code(err) != codes.Unavailable {
			return [32]byte{}, errors.Newf("Raft ingress open during startup verification: %v", err)
		}
		return verifyMVCCStartupFixture(ctx, dir, fixture.Activation, a, index, fixture.Receipt)
	})
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, clock, testMVCCActivationAuthorizer(), verify), transport)
	attachTestMVCCCertificate(t, &cfg, fixture.Receipt)
	return st, clock, cfg
}

func checkMVCCStartupCrashCut(t *testing.T, dir string, st store.MVCCStore, fixture mvccStartupFixture) {
	t.Helper()
	formatBody, err := os.ReadFile(filepath.Join(dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))
	require.NoError(t, err)
	var format store.MemComparableMigrationResult
	require.NoError(t, json.Unmarshal(formatBody, &format))
	require.Equal(t, fixture.Activation.Index, format.ReplayActivation)
	require.Equal(t, fixture.Receipt.Boundary.Commit, format.Cut.AppliedIndex)
	require.Equal(t, hex.EncodeToString(fixture.Receipt.Tag[:]), format.Cut.RaftDigest)
	index, present, err := testutil.RequireType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, format.Cut.AppliedIndex, index)
}

func checkMVCCStartupPeerPublicationRestart(t *testing.T, dir string, fixture mvccStartupFixture, expectedPeers persistedPeers) {
	t.Helper()
	st, clock, cfg := openMVCCStartupCrashFixture(t, dir, fixture)
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	conf, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	require.Equal(t, expectedPeers.Index, conf.Index)
	require.Equal(t, []uint64{raftengine.DeriveNodeID("learner")}, conf.Learners)
	require.Contains(t, conf.Members, raftengine.NativeConfigurationMember{
		ID: raftengine.DeriveNodeID("learner"), Address: "127.0.0.1:7002",
	})
	peers, err := readPersistedPeersFile(peersFilePath(dir))
	require.NoError(t, err)
	require.Equal(t, expectedPeers.Index, peers.Index)
	require.Equal(t, expectedPeers.Peers, peers.Peers)
	checkPublishedMVCCStartupReplay(t, st, filepath.Join(dir, "fsm.db"), clock)
	_, err = cfg.Transport.Send(t.Context(), nil)
	require.NoError(t, err)
}
