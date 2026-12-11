package etcd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type ownershipFSM struct {
	kv.FSM
	owner           raftengine.OwnerSnapshotCapturer
	captureErr      error
	afterRestoreErr error
	probe           ownershipProbe
	restores        atomic.Int32
	closesAtRestore atomic.Int32
}

// Instrument the real KV capture, including its completion of raw Close.
func (f *ownershipFSM) CaptureOwnerSnapshot() (Snapshot, error) {
	if f.captureErr != nil {
		return nil, f.captureErr
	}
	snapshot, err := f.owner.CaptureOwnerSnapshot()
	if err != nil {
		return nil, err
	}
	f.probe.Snapshot = snapshot
	return &f.probe, nil
}

func (f *ownershipFSM) Restore(r io.Reader) error {
	f.restores.Add(1)
	f.closesAtRestore.Store(f.probe.closes.Load())
	if err := f.FSM.Restore(r); err != nil {
		return err
	}
	return f.afterRestoreErr
}

type ownershipProbe struct {
	Snapshot
	writes, closes           atomic.Int32
	beforeWrite, beforeClose func()
	writeErr, closeErr       error
}

func (p *ownershipProbe) WriteTo(w io.Writer) (int64, error) {
	p.writes.Add(1)
	if p.beforeWrite != nil {
		p.beforeWrite()
	}
	if p.writeErr != nil {
		return 0, p.writeErr
	}
	return p.Snapshot.WriteTo(w)
}

func (p *ownershipProbe) Close() error {
	if p.beforeClose != nil {
		p.beforeClose()
	}
	err := p.Snapshot.Close()
	p.closes.Add(1)
	return errors.Join(err, p.closeErr)
}

type ownershipFixture struct {
	e        *Engine
	fsm      *ownershipFSM
	store    store.MVCCStore
	clock    *kv.HLC
	incoming raftpb.Snapshot
}

type indexedOwnershipFSM struct{ *ownershipFSM }

func (f indexedOwnershipFSM) CaptureOwnerSnapshotAt(index uint64) (Snapshot, error) {
	owner, ok := f.FSM.(interface {
		CaptureOwnerSnapshotAt(uint64) (Snapshot, error)
	})
	if !ok {
		return nil, errors.New("fixture requires indexed KV capture")
	}
	snapshot, err := owner.CaptureOwnerSnapshotAt(index)
	if err != nil {
		return nil, err
	}
	f.probe.Snapshot = snapshot
	return &f.probe, nil
}

func TestInlineIndexedCaptureRetiredBeforeExport(t *testing.T) {
	f := newOwnershipFixture(t, true)
	e := f.e
	e.fsmSnapDir = ""
	e.fsm = indexedOwnershipFSM{f.fsm}
	require.NoError(t, e.maybePersistLocalSnapshot())
	require.Len(t, e.snapshotReqCh, 1)
	// Hold the worker at its queue until receive finishes replacing Pebble.
	err := e.applyReadySnapshot(&f.incoming)
	e.startSnapshotWorker()
	t.Cleanup(func() { require.NoError(t, e.stopSnapshotWorker()) })
	result := testutil.Recv(t, e.snapshotResCh, 10*time.Second, "stale inline export")
	require.NoError(t, err)
	require.NoError(t, result.err)
	require.EqualValues(t, 1, f.fsm.closesAtRestore.Load())
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	require.Zero(t, f.fsm.probe.writes.Load())
	current, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, snapshotIndex(&f.incoming), snapshotIndex(current))
	recorder, ok := e.persist.(*mockstorage.StorageRecorder)
	require.True(t, ok)
	require.Empty(t, recorder.Action())
	value, err := f.store.GetAt(t.Context(), []byte("k"), 3)
	require.NoError(t, err)
	require.Equal(t, "received", string(value))
}

func TestInlineIndexedCapturePublication(t *testing.T) {
	for _, retire := range []bool{false, true} {
		t.Run(fmt.Sprintf("retire=%t", retire), func(t *testing.T) {
			f := newOwnershipFixture(t, false)
			e := f.e
			e.fsmSnapDir = ""
			e.fsm = indexedOwnershipFSM{f.fsm}
			req, err := e.captureLocalSnapshotRequest(e.applied)
			require.NoError(t, err)
			if retire {
				e.snapshotMu.Lock()
				err = e.retireLocalSnapshotLocked()
				e.snapshotMu.Unlock()
				require.NoError(t, err)
			}
			err = e.persistLocalSnapshot(req)
			current, readErr := e.storage.Snapshot()
			require.NoError(t, readErr)
			if retire {
				require.Error(t, err)
				require.Zero(t, f.fsm.probe.writes.Load())
				require.Equal(t, configPhaseBaseIndex, snapshotIndex(current))
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 1, f.fsm.probe.writes.Load())
				require.Equal(t, req.index, snapshotIndex(current))
				require.NotEmpty(t, current.GetData())
			}
			require.Nil(t, e.pendingLocalSnapshot)
			require.EqualValues(t, 1, f.fsm.probe.closes.Load())
		})
	}
}

func newOwnershipFixture(t *testing.T, sst bool) ownershipFixture {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir(), store.WithSSTIngestSnapshots(sst))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	clock := kv.NewHLC()
	actual := kv.NewKvFSMWithHLC(st, clock)
	owner, ok := actual.(raftengine.OwnerSnapshotCapturer)
	require.True(t, ok)
	fsm := &ownershipFSM{FSM: actual, owner: owner}
	require.NoError(t, st.PutAt(t.Context(), []byte("k"), []byte("received"), 1, 0))
	snap, err := actual.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = snap.WriteTo(&payload)
	require.NoError(t, errors.Join(err, snap.Close()))
	require.NoError(t, st.PutAt(t.Context(), []byte("k"), []byte("local"), 2, 0))

	e := &Engine{
		nodeID: 1, localID: "n1", localAddress: "127.0.0.1:7001",
		fsm: fsm, persist: mockstorage.NewStorageRecorder(""), dataDir: t.TempDir(),
		storage: etcdraft.NewMemoryStorage(),
		peers:   map[uint64]Peer{1: {NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}},
	}
	base := raftTestSnapshot(configPhaseBaseIndex, 1, []uint64{1}, nil)
	require.NoError(t, e.storage.ApplySnapshot(&base))
	entry := testEntry(configPhaseIndex, 1, nil)
	require.NoError(t, e.storage.Append([]*raftpb.Entry{&entry}))
	e.setApplied(configPhaseIndex)
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	e.snapshotEvery = 1
	e.snapshotReqCh = make(chan snapshotRequest, 1)
	e.snapshotResCh = make(chan snapshotResult, 1)
	e.snapshotStopCh = make(chan struct{})
	return ownershipFixture{e: e, fsm: fsm, store: st, clock: clock,
		incoming: raftTestSnapshot(configPhaseIndex+1, 1, []uint64{1}, payload.Bytes())}
}

func TestLocalSnapshotRestoreAfterDequeue(t *testing.T) {
	for _, sst := range []bool{false, true} {
		for _, restore := range []string{"success", "corrupt", "after-swap"} {
			t.Run(fmt.Sprintf("sst=%t/%s", sst, restore), func(t *testing.T) {
				f := newOwnershipFixture(t, sst)
				e := f.e
				switch restore {
				case "corrupt":
					f.incoming.Data = []byte("invalid KV snapshot")
				case "after-swap":
					f.fsm.afterRestoreErr = errors.New("restore failed after source swap")
				}
				req, err := e.captureLocalSnapshotRequest(e.applied)
				require.NoError(t, err)
				e.snapshotReqCh = make(chan snapshotRequest)
				e.startSnapshotWorker()
				t.Cleanup(func() { require.NoError(t, e.stopSnapshotWorker()) })
				func() {
					e.snapshotMu.Lock()
					defer e.snapshotMu.Unlock()
					// Unbuffered send returns only once the production worker has
					// dequeued. It cannot enter persistLocalSnapshot's lock yet.
					require.NoError(t, e.enqueueSnapshotRequest(req))
					err := e.applyReadySnapshotLocked(&f.incoming)
					switch restore {
					case "corrupt":
						require.Error(t, err)
					case "after-swap":
						require.ErrorIs(t, err, f.fsm.afterRestoreErr)
					default:
						require.NoError(t, err)
					}
				}()
				result := testutil.Recv(t, e.snapshotResCh, time.Second, "retired request")
				require.NoError(t, result.err)
				require.EqualValues(t, 1, f.fsm.closesAtRestore.Load())
				require.EqualValues(t, 1, f.fsm.probe.closes.Load())
				require.Zero(t, f.fsm.probe.writes.Load())
				require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, req.index))
				recorder, ok := e.persist.(*mockstorage.StorageRecorder)
				require.True(t, ok)
				require.Empty(t, recorder.Action())
				current, err := e.storage.Snapshot()
				require.NoError(t, err)
				if restore == "success" {
					require.Equal(t, snapshotIndex(&f.incoming), snapshotIndex(current))
				} else {
					require.Equal(t, configPhaseBaseIndex, snapshotIndex(current))
				}
				if restore != "corrupt" {
					value, err := f.store.GetAt(t.Context(), []byte("k"), 3)
					require.NoError(t, err)
					require.Equal(t, "received", string(value))
				}
			})
		}
	}
}

// Gate a concrete WriteTo or Close while another goroutine requests restore
// or shutdown. Cleanup releases the barrier even on an assertion failure.
func ownershipBarrier() (func(), <-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	return func() { close(entered); <-release }, entered, unblock
}

func TestLocalSnapshotWorkerWinsRestore(t *testing.T) {
	f := newOwnershipFixture(t, true)
	e := f.e
	write, writing, allowWrite := ownershipBarrier()
	closePin, closing, allowClose := ownershipBarrier()
	recorder, ok := e.persist.(*mockstorage.StorageRecorder)
	require.True(t, ok)
	var saved *raftpb.Snapshot
	e.persist = &snapshotPhaseCallbackStorage{Storage: recorder,
		beforeSave:    func(s *raftpb.Snapshot) error { saved = s; return nil },
		beforeRelease: func(*raftpb.Snapshot) error { return nil },
	}
	f.fsm.probe.beforeWrite, f.fsm.probe.beforeClose = write, closePin
	e.startSnapshotWorker()
	t.Cleanup(func() {
		allowWrite()
		allowClose()
		require.NoError(t, e.stopSnapshotWorker())
	})
	f.clock.SetPhysicalCeiling(100)
	require.NoError(t, e.maybePersistLocalSnapshot())
	testutil.Closed(t, writing, time.Second, "worker WriteTo")
	snapshotDiskRequireLocked(t, e)
	f.clock.SetPhysicalCeiling(200)
	require.NoError(t, e.snapshotConfigurations.record(configPhaseIndex+1, fullSnapshotTestConfiguration()))
	require.NoError(t, f.store.PutAt(t.Context(), []byte("k"), []byte("later"), 3, 0))
	restored := make(chan error, 1)
	go func() { restored <- e.applyReadySnapshot(&f.incoming) }()
	allowWrite()
	// The barriers establish order; these waits include real file sync and
	// restore I/O and are deadlock watchdogs, not latency assertions.
	testutil.Closed(t, closing, 10*time.Second, "worker Close")
	snapshotDiskRequireLocked(t, e)
	require.Zero(t, f.fsm.restores.Load())
	allowClose()
	require.NoError(t, testutil.Recv(t, e.snapshotResCh, 10*time.Second, "worker receipt").err)
	require.NoError(t, testutil.Recv(t, restored, 10*time.Second, "restore after worker"))
	require.EqualValues(t, 1, f.fsm.closesAtRestore.Load())
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	actions := recorder.Action()
	require.Len(t, actions, 2)
	require.Equal(t, "SaveSnap", actions[0].Name)
	require.Equal(t, "Release", actions[1].Name)
	// Inspect the bytes actually exported by the worker after the later write.
	fresh, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fresh.Close()) })
	path := fsmSnapPath(e.fsmSnapDir, configPhaseIndex)
	require.Equal(t, configPhaseIndex, snapshotIndex(saved))
	require.Equal(t, []uint64{1}, saved.GetMetadata().GetConfState().GetVoters())
	token, err := decodeSnapshotToken(saved.GetData())
	require.NoError(t, err)
	clock := kv.NewHLC()
	require.NoError(t, openAndRestoreFSMSnapshot(kv.NewKvFSMWithHLC(fresh, clock), path, token.Index, token.CRC32C))
	require.EqualValues(t, 100, clock.PhysicalCeiling())
	value, err := fresh.GetAt(t.Context(), []byte("k"), 3)
	require.NoError(t, err)
	require.Equal(t, "local", string(value))
}

func TestLocalSnapshotShutdownJoinsActiveAndDrainsBuffered(t *testing.T) {
	f := newOwnershipFixture(t, false)
	e := f.e
	closePin, closing, allowClose := ownershipBarrier()
	failure := errors.New("active pin close failure")
	f.fsm.probe.beforeClose, f.fsm.probe.closeErr = closePin, failure
	// No receipt receiver during shutdown. The active worker can only
	// exit through stop after its real pin has finished closing.
	e.snapshotResCh = nil
	e.startSnapshotWorker()
	t.Cleanup(func() {
		allowClose()
		require.ErrorIs(t, e.stopSnapshotWorker(), failure)
	})
	require.NoError(t, e.maybePersistLocalSnapshot())
	testutil.Closed(t, closing, time.Second, "active close")
	// Normal admission allows only one owner capture. Also exercise the
	// directly constructed legacy requests that can occupy the buffer.
	snap, err := f.fsm.Snapshot()
	require.NoError(t, err)
	bufferedFailure := errors.New("buffered close failure")
	buffered := &ownershipProbe{Snapshot: snap, closeErr: bufferedFailure}
	e.snapshotReqCh <- snapshotRequest{index: e.applied + 1, snapshot: buffered}
	e.closeCh, e.doneCh = make(chan struct{}), make(chan struct{})
	go func() {
		<-e.closeCh
		e.shutdown()
		close(e.doneCh)
	}()
	done := make(chan error, 1)
	go func() { done <- e.Close() }()
	testutil.Closed(t, e.snapshotStopCh, time.Second, "worker stop")
	snapshotDiskRequireLocked(t, e)
	require.Zero(t, buffered.closes.Load())
	require.Zero(t, f.fsm.probe.closes.Load())
	allowClose()
	err = testutil.Recv(t, done, time.Second, "engine close")
	for _, want := range []error{failure, bufferedFailure} {
		require.ErrorIs(t, err, want)
		require.ErrorIs(t, e.Err(), want)
		require.ErrorIs(t, e.Close(), want)
	}
	require.Empty(t, e.snapshotReqCh)
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	require.EqualValues(t, 1, buffered.closes.Load())
	require.Zero(t, buffered.writes.Load())
}

func TestLocalSnapshotCloseErrorsFenceRestoreAndPublication(t *testing.T) {
	for _, stage := range []string{"restore", "worker", "enqueue", "shutdown", "buffered"} {
		t.Run(stage, func(t *testing.T) {
			f := newOwnershipFixture(t, true)
			e := f.e
			closeErr := errors.New("injected pin close failure")
			f.fsm.probe.closeErr = closeErr
			request, err := e.captureLocalSnapshotRequest(e.applied)
			require.NoError(t, err)
			_, err = e.captureLocalSnapshotRequest(e.applied)
			require.Error(t, err, "only one capture can own the slot")
			switch stage {
			case "restore":
				require.ErrorIs(t, e.applyReadySnapshot(&f.incoming), closeErr)
			case "worker":
				writeErr := errors.New("injected export error")
				f.fsm.probe.writeErr = writeErr
				err := e.persistLocalSnapshot(request)
				require.ErrorIs(t, err, writeErr)
				require.ErrorIs(t, err, closeErr)
			case "enqueue":
				e.snapshotReqCh = nil
				e.doneCh = make(chan struct{})
				close(e.doneCh)
				err := e.enqueueSnapshotRequest(request)
				require.ErrorIs(t, err, errClosed)
				require.ErrorIs(t, err, closeErr)
			case "shutdown":
				// Owner has captured but no queue copy exists.
				require.ErrorIs(t, e.stopSnapshotWorker(), closeErr)
			case "buffered":
				require.NoError(t, e.enqueueSnapshotRequest(request))
				require.ErrorIs(t, e.stopSnapshotWorker(), closeErr)
				require.Empty(t, e.snapshotReqCh)
			}
			require.ErrorIs(t, e.persistLocalSnapshot(request), closeErr)
			require.ErrorIs(t, e.applyReadySnapshot(&f.incoming), closeErr)
			_, err = e.captureLocalSnapshotRequest(e.applied)
			require.ErrorIs(t, err, closeErr)
			require.ErrorIs(t, e.stopSnapshotWorker(), closeErr)
			require.EqualValues(t, 1, f.fsm.probe.closes.Load())
			require.Zero(t, f.fsm.restores.Load())
			if stage == "worker" {
				require.EqualValues(t, 1, f.fsm.probe.writes.Load())
			} else {
				require.Zero(t, f.fsm.probe.writes.Load())
			}
			recorder, ok := e.persist.(*mockstorage.StorageRecorder)
			require.True(t, ok)
			require.Empty(t, recorder.Action())
			current, err := e.storage.Snapshot()
			require.NoError(t, err)
			require.Equal(t, configPhaseBaseIndex, snapshotIndex(current))
		})
	}
}

func TestLocalSnapshotCaptureUsesOwnerOnlyForSynchronousFiles(t *testing.T) {
	for _, mode := range []string{"inline", "pipeline", "file"} {
		t.Run(mode, func(t *testing.T) {
			f := newOwnershipFixture(t, false)
			e := f.e
			switch mode {
			case "inline":
				e.fsmSnapDir = ""
			case "pipeline":
				e.storagePipeline = &engineStoragePipeline{}
			}
			req, err := e.captureLocalSnapshotRequest(e.applied)
			require.NoError(t, err)
			if mode == "file" {
				require.NotNil(t, f.fsm.probe.Snapshot)
				require.NoError(t, e.stopSnapshotWorker())
				require.EqualValues(t, 1, f.fsm.probe.closes.Load())
			} else {
				require.Nil(t, f.fsm.probe.Snapshot)
				require.NoError(t, req.snapshot.Close())
			}
		})
	}
}

func TestLocalSnapshotOwnerCapturePreservesDeferralAndFailure(t *testing.T) {
	f := newOwnershipFixture(t, false)
	f.fsm.captureErr = raftengine.ErrSnapshotDeferred
	require.NoError(t, f.e.maybePersistLocalSnapshot())
	require.Empty(t, f.e.snapshotReqCh)
	require.Nil(t, f.e.pendingLocalSnapshot)
	f.fsm.captureErr = errors.New("owner capture failed")
	require.ErrorIs(t, f.e.maybePersistLocalSnapshot(), f.fsm.captureErr)
	require.Empty(t, f.e.snapshotReqCh)
	require.Nil(t, f.e.pendingLocalSnapshot)
	f.fsm.captureErr = nil
	require.NoError(t, f.e.maybePersistLocalSnapshot())
	require.Len(t, f.e.snapshotReqCh, 1)
	require.NoError(t, f.e.stopSnapshotWorker())
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
}
