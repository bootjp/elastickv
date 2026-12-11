package etcd

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type receivedCutFixture struct {
	e        *Engine
	cfg      OpenConfig
	snapshot *raftpb.Snapshot
	state    *raftpb.HardState
}

func smallReceivedWAL(t *testing.T) {
	t.Helper()
	size := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 32 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = size })
}
func newReceivedCutFixture(t *testing.T) *receivedCutFixture {
	t.Helper()
	e := identityElectionEngine(t, 1)
	e.recoveredIdentity = nil
	e.localID, e.localAddress = e.peers[1].ID, e.peers[1].Address
	e.dataDir = t.TempDir()
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	cfg := OpenConfig{LocalID: e.localID, LocalAddress: e.localAddress, NodeID: 1, DataDir: e.dataDir, Bootstrap: true, StateMachine: e.fsm, Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}}
	boot, err := prepareOpenState(cfg)
	require.NoError(t, err)
	e.persist, e.storage = boot.disk.Persist, boot.disk.Storage
	t.Cleanup(func() {
		if e.persist != nil {
			require.NoError(t, e.persist.Close())
		}
	})
	s := raftTestSnapshot(10, 2, []uint64{1, 2, 3}, receivedValuePayload(t))
	return &receivedCutFixture{e: e, cfg: cfg, snapshot: &s, state: &raftpb.HardState{Commit: proto.Uint64(10), Term: proto.Uint64(2)}}
}
func (f *receivedCutFixture) stage(t *testing.T) (*receivedRecord, *receivedWALInspection) {
	t.Helper()
	p, err := pinReceivedPayload(f.e.fsmSnapDir, f.snapshot)
	require.NoError(t, err)
	defer p.close()
	peers, err := receivedRoster(f.e.peers, f.snapshot.GetMetadata().GetConfState(), f.e.peers[1])
	require.NoError(t, err)
	r, image, err := f.e.prepareReceivedRecord(f.snapshot, f.state, p, peers)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, image.spool.close()) })
	return r, image
}
func (f *receivedCutFixture) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, f.e.persist.Close())
	f.e.persist = nil
}
func nativeReceivedEntries(first, last, term uint64) []*raftpb.Entry {
	var entries []*raftpb.Entry
	for i := first; i <= last; i++ {
		entries = append(entries, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(term), Data: []byte(fmt.Sprint(term, "/", i))})
	}
	return entries
}
func TestReceivedInstallRetainedShadowAndNextAppend(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	for _, entries := range [][]*raftpb.Entry{nativeReceivedEntries(2, 12, 1), nativeReceivedEntries(7, 9, 2)} {
		require.NoError(t, f.e.persist.Save(nil, entries))
		require.NoError(t, f.e.storage.Append(entries))
	}
	last, err := f.e.storage.LastIndex()
	require.NoError(t, err)
	require.EqualValues(t, 9, last)
	r, image := f.stage(t)
	require.True(t, r.Replace)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	require.True(t, p.Pending())
	require.Empty(t, p.selected.entries)
	require.NoError(t, p.Close())
	p, err = PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	f.cfg.ReceivedSnapshotOpen = p
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.NoError(t, p.Close())
	busy, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.Error(t, err)
	require.Nil(t, busy)
	require.NoError(t, engine.Close())
	require.NoDirExists(t, filepath.Join(f.e.dataDir, r.Sibling+".retained"))
	d, err := readWALRestoreState(zap.NewNop(), filepath.Join(f.e.dataDir, walDirName), filepath.Join(f.e.dataDir, snapDirName))
	require.NoError(t, err)
	require.Empty(t, d.entries)
	require.True(t, proto.Equal(&d.hardState, f.state))
	next := nativeReceivedEntries(11, 12, 3)
	require.NoError(t, d.w.Save(&raftpb.HardState{Commit: proto.Uint64(11), Term: proto.Uint64(3)}, next))
	require.NoError(t, d.w.Close())
	d, err = readWALRestoreState(zap.NewNop(), filepath.Join(f.e.dataDir, walDirName), filepath.Join(f.e.dataDir, snapDirName))
	require.NoError(t, err)
	require.Len(t, d.entries, 2)
	for i := range next {
		require.True(t, proto.Equal(next[i], &d.entries[i]))
	}
	require.EqualValues(t, 11, d.hardState.GetCommit())
	require.NoError(t, d.w.Close())
}
func TestReceivedInstallPredecessorQuarantine(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"absent", "partial", "already-quarantined", "before-commit", "partial-sibling", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			if mode == "partial-sibling" {
				require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 11, 1)))
			}
			r, _ := f.stage(t)
			path := filepath.Join(f.e.dataDir, snapDirName, r.Descriptor)
			out := filepath.Join(f.e.dataDir, r.Sibling+".descriptor")
			stageQuarantineNames(t, f, r, mode, path, out)
			f.stop(t)
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			if mode == "ambiguous" {
				require.Error(t, err)
				require.FileExists(t, path)
				require.FileExists(t, out)
				require.FileExists(t, filepath.Join(f.e.dataDir, receivedPendingName))
				return
			}
			require.NoError(t, err)
			require.False(t, p.Pending())
			require.EqualValues(t, 1, p.SnapshotIndex())
			require.NoFileExists(t, path)
			require.NoFileExists(t, path+".broken")
			if mode == "partial" || mode == "already-quarantined" {
				content, err := os.ReadFile(out)
				require.NoError(t, err)
				require.Equal(t, "partial", string(content))
			}
			if mode == "partial-sibling" {
				require.DirExists(t, filepath.Join(f.e.dataDir, r.Sibling+".retained"))
			}
			// A later commit crosses the abandoned record at S. The exact old
			// descriptor still wins selection and the real replacement log survives.
			es := nativeReceivedEntries(2, 11, 3)
			require.NoError(t, p.selected.w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(11)}, es))
			require.NoError(t, p.Close())
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.EqualValues(t, 1, p.SnapshotIndex())
			require.EqualValues(t, 11, p.CommitIndex())
			require.Len(t, p.selected.entries, 10)
			require.NoError(t, p.Close())
		})
	}
}

func stageQuarantineNames(t *testing.T, f *receivedCutFixture, r *receivedRecord, mode, path, out string) {
	t.Helper()
	switch mode {
	case "partial", "ambiguous":
		require.NoError(t, os.WriteFile(path, []byte("partial"), 0600))
	case "already-quarantined":
		require.NoError(t, os.WriteFile(out, []byte("partial"), 0600))
	case "before-commit":
		require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	case "partial-sibling":
		require.NoError(t, os.Mkdir(filepath.Join(f.e.dataDir, r.Sibling), 0700))
	}
	if mode == "ambiguous" {
		require.NoError(t, os.WriteFile(out, []byte("collision"), 0600))
	}
}

type receivedMarkerFSM struct {
	testStateMachine
	have                  uint64
	markerErr, restoreErr error
	restores              int
}

func (f *receivedMarkerFSM) LastAppliedIndex() (uint64, bool, error) {
	return f.have, true, f.markerErr
}
func (f *receivedMarkerFSM) Restore(r io.Reader) error {
	f.restores++
	if f.restoreErr != nil {
		return f.restoreErr
	}
	return f.testStateMachine.Restore(r)
}
func (f *receivedMarkerFSM) SetDurableAppliedIndex(i uint64) error { f.have = i; return nil }
func TestReceivedInstallRepeatFullRestoreAndRoster(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.e.peers[4] = Peer{NodeID: 4, ID: "4", Address: "node-four"}
	f.snapshot.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1, 3}, Learners: []uint64{2, 4}}
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	fsm := &receivedMarkerFSM{have: 10, restoreErr: io.ErrUnexpectedEOF}
	f.cfg.StateMachine = fsm
	for i := 1; i <= 2; i++ {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Equal(t, r.Peers, p.Peers())
		f.cfg.ReceivedSnapshotOpen = p
		engine, err := Open(t.Context(), f.cfg)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Nil(t, engine)
		require.Equal(t, i, fsm.restores)
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		require.NoError(t, p.Close())
	}
	fsm.restoreErr = nil
	f.cfg.ReceivedSnapshotOpen = nil
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.Equal(t, 3, fsm.restores)
	require.NoError(t, engine.Close())
	peers, ok, err := LoadPersistedPeers(f.cfg.DataDir)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, r.Peers, peers)
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}
func TestReceivedInstallLegacyAhead(t *testing.T) {
	smallReceivedWAL(t)
	for _, tail := range []uint64{1, 10, 11} {
		t.Run(fmt.Sprint(tail), func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, tail, 1)))
			f.stop(t)
			fsm := &receivedMarkerFSM{have: 10}
			f.cfg.StateMachine = fsm
			node, err := Open(t.Context(), f.cfg)
			require.ErrorContains(t, err, "exceeds recovered commit 1")
			require.Nil(t, node)
			fsm.markerErr = io.ErrClosedPipe
			node, err = Open(t.Context(), f.cfg)
			require.ErrorIs(t, err, io.ErrClosedPipe)
			require.Nil(t, node)
			require.Zero(t, fsm.restores)
			require.EqualValues(t, 10, fsm.have)
		})
	}
}
func TestReceivedInstallCorruptionRetainsEvidence(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"missing", "corrupt", "record", "collision", "identity", "payload"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			if mode == "payload" {
				var crc uint32
				crc, _ = writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
				f.snapshot.Data = encodeSnapshotToken(10, crc)
			}
			r, image := f.stage(t)
			if mode == "collision" {
				require.ErrorIs(t, r.publish(f.cfg.DataDir), os.ErrExist)
				return
			}
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			f.stop(t)
			path := filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor)
			corruptReceivedSelection(t, f, mode, path)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.Error(t, err)
				require.Nil(t, p)
				require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
				require.NoFileExists(t, path+".broken")
				if mode == "payload" {
					require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
				}
			}
		})
	}
}

func corruptReceivedSelection(t *testing.T, f *receivedCutFixture, mode, path string) {
	t.Helper()
	switch mode {
	case "missing":
		require.NoError(t, os.Remove(path))
	case "corrupt":
		require.NoError(t, os.WriteFile(path, []byte("truncated"), 0600))
	case "record":
		require.NoError(t, os.WriteFile(filepath.Join(f.cfg.DataDir, receivedPendingName), []byte("torn"), 0600))
	case "identity":
		f.cfg.LocalID = "other"
	case "payload":
		p := fsmSnapPath(f.e.fsmSnapDir, 10)
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		b[0] ^= 1
		require.NoError(t, os.WriteFile(p, b, 0600))
	}
}
