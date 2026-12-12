package etcd

import (
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type receivedSnapshotWALBoundaryFSM struct {
	StateMachine
	afterReceipt func() error
}

func (f receivedSnapshotWALBoundaryFSM) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error,
) error {
	restorer, ok := f.StateMachine.(raftengine.SnapshotGenerationTailRestorer)
	if !ok {
		return errMVCCSnapshotGenerationRequired
	}
	return restorer.RestoreRaftSnapshotGenerationTail(r, index, commit, stamp, apply, func() error {
		if err := complete(); err != nil {
			return err
		}
		return f.afterReceipt()
	})
}

func TestReceivedSnapshotRetiresExchangeArtifactsAfterPublication(t *testing.T) {
	for _, name := range []string{"success", "failure-after-receipt"} {
		t.Run(name, func(t *testing.T) {
			checkReceivedSnapshotExchangeArtifacts(t, name != "success")
		})
	}
}

func checkReceivedSnapshotExchangeArtifacts(t *testing.T, fail bool) {
	t.Helper()
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	j := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, j.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	persist := prepared.disk.Persist
	t.Cleanup(func() { require.NoError(t, closePersist(persist)) })

	fsmSwap := filepath.Join(dir, atomicdir.SnapshotGenerationSwapDir)
	walSwap := filepath.Join(dir, mvccReceivedWALDir)
	afterReceiptErr := errors.New("injected failure after canonical WAL receipt")
	receiptObserved := false
	fsm := receivedSnapshotWALBoundaryFSM{StateMachine: cfg.StateMachine, afterReceipt: func() error {
		var receipt mvccWALRecoveryReceipt
		require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &receipt))
		require.Equal(t, uint64(snapshotCrashIndex), receipt.Boundary.Commit)
		require.Equal(t, j.current, receipt)
		require.DirExists(t, fsmSwap)
		require.DirExists(t, walSwap)
		receiptObserved = true
		if fail {
			return afterReceiptErr
		}
		return nil
	}}
	peer := prepared.peers[0]
	engine := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: fsm, raftCutoverIndex: orInertCutover(nil), nodeID: peer.NodeID}
	term := j.current.Boundary.Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term)
	err = engine.installReceivedMVCCReady(etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: snapshot.Metadata.Index},
	})
	require.True(t, receiptObserved)
	if fail {
		require.ErrorIs(t, err, afterReceiptErr)
		require.DirExists(t, fsmSwap)
		require.DirExists(t, walSwap)
		_, err := st.GetAt(t.Context(), []byte("key"), 2)
		require.ErrorContains(t, err, "requires recovery before serving operations")
		return
	}
	require.NoError(t, err)
	require.NoDirExists(t, fsmSwap)
	require.NoDirExists(t, walSwap)
}
