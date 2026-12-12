package etcd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestReceivedWALIdentityFrameBudget(t *testing.T) {
	smallReceivedWAL(t)
	dir := filepath.Join(t.TempDir(), walDirName)
	w, err := wal.Create(zap.NewNop(), dir, make([]byte, receivedMaxFrame))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	_, err = receivedWALMetadata(dir)
	require.ErrorIs(t, err, errReceivedFrameBudget, "metadata")
	segments, err := inspectNamespaceWAL(dir)
	require.NoError(t, err)
	path := filepath.Join(dir, segments.segments[0])
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	var word [8]byte
	binary.LittleEndian.PutUint64(word[:], receivedMaxFrame+8)
	_, err = f.WriteAt(word[:], 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = receivedWALMetadata(dir)
	require.ErrorIs(t, err, errReceivedFrameBudget, "CRC initializer")
}

func TestReceivedWALPendingPredecessorSuffix(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	entries := nativeReceivedEntries(2, 5, 1)
	require.NoError(t, f.e.persist.Save(nil, entries))
	r, _ := f.stage(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	f.stop(t)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Equal(t, r.Before.Index, p.SnapshotIndex())
		require.Equal(t, r.BeforeCommit, p.CommitIndex())
		require.Len(t, p.selected.entries, len(entries))
		for i := range entries {
			require.True(t, proto.Equal(entries[i], &p.selected.entries[i]))
		}
		require.NoError(t, p.Close())
	}
}

const pendingHeapCut = 289 // 288 covered 256 KiB entries, 72 MiB in total.

func TestReceivedWALPendingCrashHeap(t *testing.T) {
	if root := os.Getenv("EKV_TEST_PENDING_HEAP_ROOT"); root != "" {
		pendingHeapCrashChild(t, root, os.Getenv("EKV_TEST_PENDING_HEAP_PHASE"))
		t.Fatal("missing crash")
	}
	smallReceivedWAL(t)
	wal.SegmentSizeBytes = 8 << 20
	f := newReceivedCutFixture(t)
	f.snapshot.Metadata.Index = proto.Uint64(pendingHeapCut)
	f.state.Commit = proto.Uint64(pendingHeapCut)
	body := bytes.Repeat([]byte{0x5a}, 256<<10)
	for first := uint64(2); first <= pendingHeapCut; first += 8 {
		batch := nativeReceivedEntries(first, first+7, 1)
		for _, entry := range batch {
			entry.Data = body
		}
		require.NoError(t, f.e.persist.Save(nil, batch))
	}
	f.stage(t)
	f.stop(t)
	exe, err := os.Executable()
	require.NoError(t, err)
	for _, phase := range []string{"save", "select"} {
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestReceivedWALPendingCrashHeap$", "-test.v")
		cmd.Env = append(os.Environ(), "EKV_TEST_PENDING_HEAP_ROOT="+f.cfg.DataDir, "EKV_TEST_PENDING_HEAP_PHASE="+phase)
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", out)
		require.Equal(t, receivedCrashExit, exit.ExitCode(), "%s", out)
		t.Logf("%s", out)
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	}
	p, marker := selectPendingHeapCut(t, f.cfg)
	f.cfg.StateMachine, f.cfg.ReceivedSnapshotOpen = marker, p
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.EqualValues(t, pendingHeapCut, engine.AppliedIndex())
	require.EqualValues(t, pendingHeapCut, marker.have)
	require.NoError(t, engine.Close())
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}

func pendingHeapCrashChild(t *testing.T, root, phase string) {
	t.Helper()
	cfg := OpenConfig{DataDir: root, NodeID: 1, LocalID: "1", LocalAddress: "127.0.0.1:7001"}
	if phase == "save" {
		snapDir := filepath.Join(root, snapDirName)
		logger := zap.NewNop()
		d, err := readWALRestoreState(logger, filepath.Join(root, walDirName), snapDir)
		require.NoError(t, err)
		candidate := raftTestSnapshot(pendingHeapCut, 2, []uint64{1, 2, 3}, receivedValuePayload(t))
		hs := proto.CloneOf(&d.hardState)
		hs.Term, hs.Commit, hs.Vote = proto.Uint64(2), proto.Uint64(pendingHeapCut), nil
		rootDir, err := openOwnedRaftDirectory(snapDir)
		require.NoError(t, err)
		writer := newCheckpointStorage(logger, d.w, rootDir)
		require.NoError(t, saveReceivedCut(writer, root, &candidate, hs))
	} else {
		require.Equal(t, "select", phase)
		selectPendingHeapCut(t, cfg)
	}
	os.Exit(receivedCrashExit)
}

func selectPendingHeapCut(t *testing.T, cfg OpenConfig) (*ReceivedSnapshotOpen, *receivedMarkerFSM) {
	t.Helper()
	stop := sampleReceivedHeap()
	defer stop()
	p, err := PrepareReceivedSnapshotOpen(cfg)
	require.NoError(t, err)
	require.True(t, p.Pending())
	require.Equal(t, SnapshotCut{Index: pendingHeapCut, Term: 2}, p.SnapshotCut())
	require.EqualValues(t, pendingHeapCut, p.CommitIndex())
	require.EqualValues(t, 2, p.selected.hardState.GetTerm())
	require.Zero(t, p.selected.hardState.GetVote())
	require.Empty(t, p.selected.entries)
	marker := &receivedMarkerFSM{have: 1}
	require.NoError(t, p.RestorePendingFSM(marker))
	// Open publishes the marker after the selected FSM and WAL are claimed.
	require.EqualValues(t, 1, marker.have)
	require.Equal(t, 1, marker.restores)
	require.Equal(t, [][]byte{[]byte("received value")}, marker.Applied())
	peak := stop()
	t.Logf("pending selection incremental heap %.2f MiB", float64(peak)/(1<<20))
	require.LessOrEqual(t, peak, uint64(64<<20))
	return p, marker
}

func TestReceivedWALPendingConflictingSnapshot(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stage(t)
	other := proto.CloneOf(f.snapshot)
	other.Metadata.ConfState.Voters = []uint64{1, 2}
	// Seed the legacy conflicting marker while leaving the candidate name
	// vacant for the live writer.
	storage, ok := f.e.persist.(*nativeRaftStorage)
	require.True(t, ok)
	require.NoError(t, storage.writeRaftSnapshotMarker(other))
	require.NoError(t, saveReceivedCut(f.e.persist, f.cfg.DataDir, f.snapshot, f.state))
	f.stop(t)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.Nil(t, p)
		require.ErrorContains(t, err, "conflicting selected WAL snapshot")
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	}
}

func TestReceivedPendingSnapshotAboveCommit(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stage(t)
	require.NoError(t, saveReceivedCut(f.e.persist, f.cfg.DataDir, f.snapshot, f.state))
	other := walSnapshotFor(*f.snapshot)
	other.Index = proto.Uint64(12)
	storage, ok := f.e.persist.(*nativeRaftStorage)
	require.True(t, ok, "expected native storage, got %T", f.e.persist)
	require.NoError(t, storage.w.SaveSnapshot(&other))
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	if p != nil {
		require.NoError(t, p.Close())
	}
	require.ErrorContains(t, err, "above commit")
	require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}

func TestReceivedPendingOverwrittenPredecessorHeap(t *testing.T) {
	smallReceivedWAL(t)
	wal.SegmentSizeBytes = 8 << 20
	f := newReceivedCutFixture(t)
	count := 1536
	if os.Getenv("EKV_RECEIVED_WAL_ENTRIES") == "100000" {
		count = 100000
	}
	body := make([]byte, 64<<10)
	for first := 2; first < count+2; first += 32 {
		batch := nativeReceivedEntries(uint64(first), uint64(min(first+31, count+1)), 1)
		for _, entry := range batch {
			entry.Data = body
		}
		require.NoError(t, f.e.persist.Save(nil, batch))
	}
	last := nativeReceivedEntries(2, 2, 2)
	require.NoError(t, f.e.persist.Save(nil, last))
	r, _ := f.stage(t)
	f.stop(t)
	stop := sampleReceivedHeap()
	defer stop()
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Len(t, p.selected.entries, 1)
		require.True(t, proto.Equal(last[0], &p.selected.entries[0]))
		require.NoDirExists(t, r.rollbackStage(f.cfg.DataDir)+".compact")
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, r.Sibling+receivedReclaimSuffix))
		require.NoError(t, p.Close())
	}
	peak := stop()
	t.Logf("%d overwritten 64 KiB entries, restart peak incremental heap %d bytes", count, peak)
	require.Less(t, peak, uint64(64<<20))
}

func TestReceivedPendingPredecessorExchangeRetry(t *testing.T) {
	smallReceivedWAL(t)
	for _, tamper := range []bool{false, true} {
		f := newReceivedCutFixture(t)
		original := nativeReceivedEntries(2, 9, 1)
		for _, entry := range original {
			entry.Data = make([]byte, 96<<10)
		}
		require.NoError(t, f.e.persist.Save(nil, original))
		last := nativeReceivedEntries(3, 3, 2)
		require.NoError(t, f.e.persist.Save(nil, last))
		r, _ := f.stage(t)
		require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
		f.stop(t)

		root, err := baselineLockDirectory(f.cfg.DataDir)
		require.NoError(t, err)
		interrupted := errors.New("stop before pending retirement")
		_, err = preparePinnedReceivedWithSync(f.cfg, root, func(*os.File) error { return interrupted })
		require.ErrorIs(t, err, interrupted)
		require.NoError(t, root.Close())
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		if tamper {
			wdir := filepath.Join(f.cfg.DataDir, walDirName)
			s := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
			w, state, entries, err := openAndReadWAL(zap.NewNop(), wdir, walSnapshotFor(s))
			require.NoError(t, err)
			require.EqualValues(t, 1, state.GetCommit())
			require.Len(t, entries, 2)
			require.True(t, proto.Equal(last[0], &entries[1]))
			require.NoError(t, w.Save(nil, nativeReceivedEntries(3, 3, 3)))
			require.NoError(t, w.Close())
		}
		// Keep the retired marker referenced so the first reclamation defers.
		dir := f.cfg.DataDir
		retained := r.rollbackStage(dir) + ".compact"
		hold := filepath.Join(dir, "held-marker")
		require.NoError(t, os.Link(filepath.Join(retained, receivedPendingName), hold))
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		if tamper {
			require.Error(t, err)
			require.Nil(t, p)
			require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			continue
		}
		require.NoError(t, err)
		require.Len(t, p.selected.entries, 2)
		require.True(t, proto.Equal(original[0], &p.selected.entries[0]))
		require.True(t, proto.Equal(last[0], &p.selected.entries[1]))
		require.NoError(t, p.Close())
		require.NoFileExists(t, filepath.Join(dir, receivedPendingName))
		receipt := filepath.Join(dir, r.Sibling+receivedReclaimSuffix)
		require.FileExists(t, receipt)
		require.NoError(t, os.Remove(hold))
		// Simulate interruption after one segment unlink. Only receipt-bound
		// files from the same verified selection may be removed on retry.
		require.NoError(t, os.Remove(filepath.Join(retained, walDirName, nativeFirstSegment)))
		p, err = PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.True(t, proto.Equal(last[0], &p.selected.entries[1]))
		require.NoError(t, p.Close())
		require.NoDirExists(t, retained)
		require.NoFileExists(t, receipt)
	}
}

func TestReceivedPendingSelectedInlinePredecessorHeap(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	body := make([]byte, 64<<20)
	body[len(body)-1] = 9
	s := raftTestSnapshot(2, 1, []uint64{1, 2, 3}, body)

	require.NoError(t, f.e.persist.SaveSnap(&s))
	require.NoError(t, f.e.storage.ApplySnapshot(&s))
	require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)}, nil))
	f.stage(t)
	f.stop(t)
	stop := sampleReceivedHeap()
	defer stop()
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.True(t, proto.Equal(&s, raftpb.EnsureSnapshot(&p.selected.snapshot)))
	peak := stop()
	t.Logf("selected inline predecessor, resident body %d bytes, incremental heap %d bytes", len(body), peak)
	require.Less(t, peak, uint64(len(body)+16<<20))
}

func TestReceivedPendingPredecessorCrashBeforeRename(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	entries := nativeReceivedEntries(2, 9, 1)
	for _, entry := range entries {
		entry.Data = make([]byte, 96<<10)
	}
	require.NoError(t, f.e.persist.Save(nil, entries))
	last := nativeReceivedEntries(3, 3, 2)
	require.NoError(t, f.e.persist.Save(nil, last))
	r, _ := f.stage(t)
	f.stop(t)
	dir := f.cfg.DataDir
	w, err := inspectReceivedWAL(dir, filepath.Join(dir, walDirName), r.After.Index, false)
	require.NoError(t, err)
	plan, err := predecessorReplayPlan(w, r)
	require.NoError(t, err)
	tmp := filepath.Join(dir, predecessorTempPrefix+"12345")
	require.NoError(t, plan.build(dir, tmp, r))
	require.NoError(t, w.spool.close())
	selected, err := os.Stat(filepath.Join(tmp, walDirName))
	require.NoError(t, err)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Len(t, p.selected.entries, 2)
		require.True(t, proto.Equal(last[0], &p.selected.entries[1]))
		require.NoError(t, p.Close())
		require.NoError(t, verifySelectedPath(filepath.Join(dir, walDirName), selected))
		require.NoDirExists(t, tmp)
		require.NoDirExists(t, r.rollbackStage(dir)+".compact")
		require.NoFileExists(t, filepath.Join(dir, receivedPendingName))
		require.NoFileExists(t, filepath.Join(dir, r.Sibling+receivedReclaimSuffix))
	}
}

func TestReceivedSiblingRejectsReplacedCheckpointDirectory(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	entries := nativeReceivedEntries(2, 12, 1)
	require.NoError(t, f.e.persist.Save(nil, entries))
	r, image := f.stage(t)
	require.True(t, r.Replace)
	w, err := r.seedSibling(f.cfg.DataDir, image)
	require.NoError(t, err)
	dir := filepath.Join(f.cfg.DataDir, snapDirName)
	replaceCheckpointDirectory(t, dir, r.Before.name())
	active := filepath.Join(f.cfg.DataDir, walDirName)
	before, err := os.Stat(active)
	require.NoError(t, err)
	segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, r.Sibling, walDirName))
	require.ErrorContains(t, f.e.installReceivedSibling(r, w, f.snapshot, f.state), "checkpoint directory changed")
	lock, err := fileutil.TryLockFile(segment, os.O_RDWR, 0)
	require.NoError(t, err)
	require.NoError(t, lock.Close())
	after, err := os.Stat(active)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	for _, path := range []string{dir, dir + ".original"} {
		require.NoFileExists(t, filepath.Join(path, r.Descriptor))
	}
	f.stop(t)
	require.NoError(t, os.Rename(dir, dir+".foreign"))
	require.NoError(t, os.Rename(dir+".original", dir))
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.Equal(t, r.Before.Index, p.SnapshotIndex())
	require.Len(t, p.selected.entries, len(entries))
	for i := range entries {
		require.True(t, proto.Equal(entries[i], &p.selected.entries[i]))
	}
}
