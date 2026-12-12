package etcd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type receivedSnapshotWALBoundaryFSM struct {
	StateMachine
	afterReceipt func() error
	afterRestore func(raftengine.ReceivedSnapshotOwner) error
}

func (f receivedSnapshotWALBoundaryFSM) RestorePendingRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error,
) (raftengine.ReceivedSnapshotOwner, error) {
	restorer, ok := f.StateMachine.(raftengine.PendingSnapshotTailRestorer)
	if !ok {
		return nil, errMVCCSnapshotGenerationRequired
	}
	owner, err := restorer.RestorePendingRaftSnapshotGenerationTail(r, index, commit, stamp, apply, func() error {
		if err := complete(); err != nil {
			return err
		}
		return f.afterReceipt()
	})
	if err == nil {
		err = f.afterRestore(owner)
	}
	return owner, err
}

func TestReceivedSnapshotRetiresExchangeArtifactsAfterPublication(t *testing.T) {
	for _, name := range []string{"success", "failure-after-receipt", "failure-after-restore", "payload-removed", "peer-file-failure"} {
		t.Run(name, func(t *testing.T) {
			checkReceivedSnapshotExchangeArtifacts(t, name)
		})
	}
}

func checkReceivedSnapshotExchangeArtifacts(t *testing.T, phase string) {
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
		if phase == "failure-after-receipt" {
			return afterReceiptErr
		}
		return nil
	}, afterRestore: func(selected raftengine.ReceivedSnapshotOwner) error {
		// The real KV restore has returned and released its maintenance lock.
		// Wait for a caller holding the original store to attempt every access.
		done := make(chan struct{})
		go func() {
			defer close(done)
			assertReceivedStoreFenced(t, st, snapshotCrashIndex)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("public access waited for its Raft publication callback")
		}
		index, present, err := selected.Reader().LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		require.EqualValues(t, snapshotCrashIndex, index)
		if phase == "failure-after-restore" {
			return afterReceiptErr
		}
		if phase == "payload-removed" {
			return os.Remove(fsmSnapPath(filepath.Join(dir, fsmSnapDirName), snapshotCrashIndex))
		}
		return nil
	}}
	peer := prepared.peers[0]
	engine := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: fsm, raftCutoverIndex: orInertCutover(nil), nodeID: peer.NodeID}
	term := j.current.Boundary.Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term)
	wantErr := afterReceiptErr
	switch phase {
	case "peer-file-failure":
		engine.dataDir = filepath.Join(dir, "occupied")
		require.NoError(t, os.WriteFile(engine.dataDir, nil, 0600))
		wantErr = syscall.ENOTDIR
	case "payload-removed":
		wantErr = os.ErrNotExist
	}
	err = engine.installReceivedMVCCReady(etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: snapshot.Metadata.Index},
	})
	require.True(t, receiptObserved)
	if phase != "success" {
		require.ErrorIs(t, err, wantErr)
		require.DirExists(t, fsmSwap)
		require.DirExists(t, walSwap)
		assertReceivedStoreFenced(t, st, snapshotCrashIndex)
		require.Zero(t, engine.AppliedIndex())
		require.True(t, engine.ReadinessState().Restoring)
		return
	}
	require.NoError(t, err)
	require.NoDirExists(t, fsmSwap)
	require.NoDirExists(t, walSwap)
	handle, err := testutil.RequireType[store.IndexedOwnerSnapshotCapturer](t, st).CaptureOwnerSnapshotAt(snapshotCrashIndex)
	require.NoError(t, err)
	_, err = handle.WriteTo(io.Discard)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
}

func assertReceivedStoreFenced(t *testing.T, st store.MVCCStore, commit uint64) {
	t.Helper()
	key := []byte("key")
	_, err := st.GetAt(t.Context(), key, 2)
	require.ErrorContains(t, err, "requires recovery")
	require.ErrorContains(t, st.PutAt(t.Context(), key, []byte("interleaved"), 4, 0), "requires recovery")
	indexed := testutil.RequireType[store.IndexedOwnerSnapshotCapturer](t, st)
	for _, capture := range []func() (store.Snapshot, error){st.Snapshot,
		testutil.RequireType[store.OwnerSnapshotCapturer](t, st).CaptureOwnerSnapshot,
		func() (store.Snapshot, error) { return indexed.CaptureOwnerSnapshotAt(commit + 1) }} {
		handle, err := capture()
		require.Nil(t, handle)
		require.ErrorContains(t, err, "requires recovery")
	}
}
