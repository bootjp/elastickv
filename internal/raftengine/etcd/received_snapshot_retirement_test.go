package etcd

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestRollbackNativeCreateTemp(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"first-segment", "snapshot", "partial-snapshot", "wrong-marker", "occupied", "extra-file", "foreign-segment"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			dir := f.cfg.DataDir
			stage := r.rollbackStage(dir)
			temp := stage + ".tmp"
			marker := stage + ".building"
			if mode == "wrong-marker" {
				require.NoError(t, os.WriteFile(marker, []byte("foreign"), 0600))
			} else {
				require.NoError(t, os.Link(filepath.Join(dir, receivedPendingName), marker))
			}
			require.NoError(t, os.Mkdir(temp, 0700))
			segment := filepath.Join(temp, nativeFirstSegment)
			content := interruptedCreateBytes(t, mode, r)
			require.NoError(t, os.WriteFile(segment, content, 0600))
			info, err := os.Stat(segment)
			require.NoError(t, err)
			id, err := reclaimID(info)
			require.NoError(t, err)
			dst := fmt.Sprintf("%s.interrupted-%d", temp, id.Inode)
			if mode == "occupied" {
				require.NoError(t, os.WriteFile(dst, []byte("foreign"), 0600))
			}
			if mode == "extra-file" {
				require.NoError(t, os.WriteFile(filepath.Join(temp, "foreign"), []byte("foreign"), 0600))
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				check := segment
				switch mode {
				case "first-segment", "snapshot", "partial-snapshot":
					require.NoError(t, err)
					require.Equal(t, r.Before.Index, p.SnapshotIndex())
					require.Equal(t, r.BeforeCommit, p.CommitIndex())
					require.NoError(t, p.Close())
					check = filepath.Join(dst, filepath.Base(segment))
				default:
					require.Error(t, err)
					foreign := map[string]string{"occupied": dst, "extra-file": filepath.Join(temp, "foreign"), "wrong-marker": marker, "foreign-segment": segment}[mode]
					b, err := os.ReadFile(foreign)
					require.NoError(t, err)
					require.Equal(t, "foreign", string(b))
				}
				b, err := os.ReadFile(check)
				require.NoError(t, err)
				require.Equal(t, string(content), string(b))
			}
		})
	}
}

func interruptedCreateBytes(t *testing.T, mode string, r *receivedRecord) []byte {
	t.Helper()
	switch mode {
	case "foreign-segment":
		return []byte("foreign")
	case "snapshot", "partial-snapshot":
		seed := filepath.Join(t.TempDir(), walDirName)
		w, err := wal.Create(zap.NewNop(), seed, r.Metadata)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		content, err := os.ReadFile(filepath.Join(seed, nativeFirstSegment))
		require.NoError(t, err)
		if mode == "partial-snapshot" {
			clear(content[22:])
		}
		return content
	default:
		return nil
	}
}

func TestReceivedReclaimAcrossCrashes(t *testing.T) {
	smallReceivedWAL(t)
	if phase := os.Getenv("EKV_TEST_RECLAIM"); phase != "" {
		crashReceivedReclaim(t, phase)
		return
	}
	f := newReceivedCutFixture(t)
	dir := f.cfg.DataDir
	foreign := filepath.Join(dir, "received-wal-unowned.retained")
	require.NoError(t, os.Mkdir(foreign, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(foreign, "keep"), []byte("foreign"), 0600))
	for _, cut := range []uint64{10, 20} {
		first, err := f.e.storage.LastIndex()
		require.NoError(t, err)
		require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(first+1, cut+1, cut/10)))
		f.snapshot.Metadata.Index = proto.Uint64(cut)
		f.state.Commit = proto.Uint64(cut)
		r, image := f.stage(t)
		require.True(t, r.Replace)
		require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
		require.NoError(t, savePersistedPeers(dir, cut, r.Peers))
		f.stop(t)
		base := filepath.Join(dir, r.Sibling+".retained")
		removal := "during-removal"
		if cut == 20 {
			removal = "after-removal"
		}
		for _, phase := range []string{"before-unlink", removal} {
			exe, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestReceivedReclaimAcrossCrashes$")
			cmd.Dir, cmd.Env = dir, []string{"EKV_TEST_RECLAIM=" + phase}
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, receivedCrashExit, exit.ExitCode(), "%s", out)
			if phase == "before-unlink" {
				require.DirExists(t, base)
			}
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.Equal(t, phase == "before-unlink", p.Pending())
			require.Equal(t, cut, p.CommitIndex())
			require.Equal(t, cut, p.SnapshotIndex())
			require.NoError(t, p.Close())
		}
		require.NoDirExists(t, base)
		require.NoFileExists(t, filepath.Join(dir, r.Sibling+receivedReclaimSuffix))
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Equal(t, cut, p.SnapshotIndex())
		require.NoError(t, p.Close())
		b, err := os.ReadFile(filepath.Join(foreign, "keep"))
		require.NoError(t, err)
		require.Equal(t, "foreign", string(b))
		sm := &testStateMachine{}
		f.cfg.StateMachine = sm
		node, err := Open(t.Context(), f.cfg)
		require.NoError(t, err)
		require.Equal(t, cut, node.AppliedIndex())
		require.Equal(t, [][]byte{[]byte("received value")}, sm.Applied())
		require.NoError(t, node.Close())
		if cut == 10 {
			boot, err := prepareOpenState(f.cfg)
			require.NoError(t, err)
			f.e.persist, f.e.storage = boot.disk.Persist, boot.disk.Storage
		}
	}
}

func crashReceivedReclaim(t *testing.T, phase string) {
	t.Helper()
	guard, err := baselineLockDirectory(".")
	require.NoError(t, err)
	r, err := pendingReceivedRecord(".")
	require.NoError(t, err)
	require.NotNil(t, r)
	require.NoError(t, r.retireSibling(".", true))
	require.NoError(t, r.publishReclaim("."))
	switch phase {
	case "during-removal":
		require.NoError(t, r.retire("."))
		require.NoError(t, unlinkReclaimEntry(receivedTestSegment(t, r.Sibling+".retained")))
	case "after-removal":
		require.NoError(t, r.retire("."))
		base := r.Sibling + ".retained"
		tree, err := retainedInventory(base)
		require.NoError(t, err)
		proof := receivedReclaim{Tree: tree}
		require.NoError(t, proof.removeRetained(base))
		require.NoError(t, baselineSyncDirectory("."))
	}
	runtime.KeepAlive(guard)
	os.Exit(receivedCrashExit)
}

func TestReceivedReclaimPreservesReferences(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"linked", "reader", "foreign", "replaced-segment", "occupied-sibling"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 12, 1)))
			r, image := f.stage(t)
			require.True(t, r.Replace)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			require.NoError(t, savePersistedPeers(f.cfg.DataDir, r.After.Index, r.Peers))
			f.stop(t)
			dir := f.cfg.DataDir
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.True(t, p.Pending())
			require.NoError(t, r.publishReclaim(dir))
			require.NoError(t, r.retire(dir))
			base := filepath.Join(dir, r.Sibling+".retained")
			segment := receivedTestSegment(t, base)
			release := holdReceivedReference(t, mode, dir, r.Sibling, segment)
			before, err := baselineTreeDigest(t.Context(), base, "")
			require.NoError(t, err)
			require.NoError(t, p.Close())
			for range 2 {
				p, err = PrepareReceivedSnapshotOpen(f.cfg)
				require.NoError(t, err)
				require.False(t, p.Pending())
				require.Equal(t, r.After.Index, p.SnapshotIndex())
				require.NoError(t, p.Close())
				after, err := baselineTreeDigest(t.Context(), base, "")
				require.NoError(t, err)
				require.Equal(t, before, after)
			}
			release()
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.NoError(t, p.Close())
			require.NoDirExists(t, base)
		})
	}
}

func TestReceivedReclaimPreservesCopiedWAL(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 12, 1)))
	r, image := f.stage(t)
	require.True(t, r.Replace)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	base := filepath.Join(f.cfg.DataDir, r.Sibling+".retained")
	segment := receivedTestSegment(t, base)
	data, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.NoError(t, os.Rename(segment, filepath.Join(f.cfg.DataDir, "original-segment")))
	require.NoError(t, os.WriteFile(segment, data, 0600))
	require.NoError(t, p.Close())
	for range 2 {
		node, err := Open(t.Context(), f.cfg)
		require.NoError(t, err)
		require.Equal(t, r.After.Index, node.AppliedIndex())
		require.NoError(t, node.Close())
		after, err := os.ReadFile(segment)
		require.NoError(t, err)
		require.Equal(t, data, after)
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	}
}

func holdReceivedReference(t *testing.T, mode, dir, sibling, segment string) func() {
	t.Helper()
	var path string
	switch mode {
	case "reader":
		lock, err := fileutil.TryLockFile(segment, os.O_RDWR, 0)
		require.NoError(t, err)
		return func() { require.NoError(t, lock.Close()) }
	case "linked":
		path = filepath.Join(dir, "backup.wal")
		require.NoError(t, os.Link(segment, path))
	case "foreign":
		path = filepath.Join(filepath.Dir(segment), "foreign")
		require.NoError(t, os.WriteFile(path, []byte("keep"), 0600))
	case "replaced-segment":
		path = filepath.Join(dir, "original.wal")
		require.NoError(t, os.Rename(segment, path))
		require.NoError(t, os.WriteFile(segment, []byte("foreign"), 0600))
		return func() { require.NoError(t, os.Rename(path, segment)) }
	case "occupied-sibling":
		path = filepath.Join(dir, sibling)
		require.NoError(t, os.WriteFile(path, []byte("keep"), 0600))
	}
	return func() { require.NoError(t, os.Remove(path)) }
}

func TestReceivedInstallColdBarrierFailure(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	guard, err := baselineLockDirectory(f.cfg.DataDir)
	require.NoError(t, err)
	walDir := filepath.Join(f.cfg.DataDir, walDirName)
	cold, err := readRuntimeNamespaceWAL(walDir)
	require.NoError(t, err)
	p := &ReceivedSnapshotOpen{cfg: f.cfg, root: guard}
	err = p.selectCandidate(walDir, r, cold, func(dir string, paths []string) error {
		require.Equal(t, f.cfg.DataDir, dir)
		require.Equal(t, cold.segmentPaths, paths)
		return io.ErrClosedPipe
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.False(t, p.Pending())
	require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	require.NoError(t, p.Close())
	retry, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	require.True(t, retry.Pending())
	require.NoError(t, retry.Close())
}

func TestReceivedInstallDescriptorSyncFailure(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, _ := f.stage(t)
	err := saveReceivedCutWithDirectorySync(f.e.persist, f.cfg.DataDir, f.snapshot, f.state, func(dir string) error {
		require.Equal(t, filepath.Join(f.cfg.DataDir, snapDirName), dir)
		return io.ErrClosedPipe
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.False(t, p.Pending())
	require.EqualValues(t, 1, p.CommitIndex())
	require.FileExists(t, filepath.Join(f.cfg.DataDir, r.Sibling+".descriptor"))
}

func TestReceivedInstallInterruptedRetirement(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"unlink", "parent-sync", "parent-sync-lost"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			rec, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(rec, image, f.snapshot, f.state))
			require.NoError(t, savePersistedPeers(f.cfg.DataDir, 10, rec.Peers))
			f.stop(t)
			// The setter and complete store already cover S when removal begins.
			marker := &receivedMarkerFSM{have: 10}
			f.cfg.StateMachine = marker
			journal := filepath.Join(f.cfg.DataDir, receivedPendingName)
			saved, err := os.ReadFile(journal)
			require.NoError(t, err)
			refuse := func(string) error { return io.ErrClosedPipe }
			if mode == "unlink" {
				err = rec.retireWith(f.cfg.DataDir, refuse, func(string) error { t.Fatal("synced after failed unlink"); return nil })
			} else {
				err = rec.retireWith(f.cfg.DataDir, os.Remove, refuse)
			}
			require.ErrorIs(t, err, io.ErrClosedPipe)
			if mode == "parent-sync-lost" {
				require.NoError(t, os.WriteFile(journal, saved, 0600))
			}
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.Equal(t, mode != "parent-sync", p.Pending())
			f.cfg.ReceivedSnapshotOpen = p
			node, err := Open(t.Context(), f.cfg)
			require.NoError(t, err)
			require.NoError(t, node.Close())
			require.NoFileExists(t, journal)
			// Subsequent committed history must survive both possible removal outcomes.
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.False(t, p.Pending())
			next := nativeReceivedEntries(11, 11, 3)
			next[0].Data = encodeProposalEnvelope(0, []byte("later"))
			require.NoError(t, p.selected.w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(11)}, next))
			require.NoError(t, p.Close())
			f.cfg.ReceivedSnapshotOpen = nil
			for range 2 {
				sm := &testStateMachine{}
				f.cfg.StateMachine = sm
				reopened, err := Open(t.Context(), f.cfg)
				require.NoError(t, err)
				require.EqualValues(t, 11, reopened.AppliedIndex())
				require.Equal(t, [][]byte{[]byte("received value"), []byte("later")}, sm.Applied())
				require.NoError(t, reopened.Close())
			}
		})
	}
}

func TestReceivedInstallRosterRefusesAmbiguity(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"equal", "ahead", "address", "local", "missing", "backup", "alias"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			rec, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(rec, image, f.snapshot, f.state))
			f.stop(t)
			stageReceivedRosterAmbiguity(t, f, rec, mode)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.Error(t, err)
				require.Nil(t, p)
				require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			}
		})
	}
}

func stageReceivedRosterAmbiguity(t *testing.T, f *receivedCutFixture, rec *receivedRecord, mode string) {
	t.Helper()
	peers, ok, err := loadPersistedPeersState(f.cfg.DataDir)
	require.NoError(t, err)
	require.True(t, ok)
	switch mode {
	case "equal":
		peers.Index = 10
		peers.Peers[1].Suffrage = SuffrageLearner
	case "ahead":
		peers.Index = 11
	case "address":
		peers.Peers[1].Address = "changed"
	case "local":
		f.cfg.LocalAddress = "new-local"
	case "missing":
		require.NoError(t, os.Remove(peersFilePath(f.cfg.DataDir)))
	case "backup", "alias":
		src := filepath.Join(f.cfg.DataDir, snapDirName, rec.Descriptor)
		dst := src + pipelineSnapshotBackupSuffix
		if mode == "alias" {
			dst = filepath.Join(f.cfg.DataDir, snapDirName, "0000000000000002-000000000000000b.snap")
		}
		require.NoError(t, os.Link(src, dst))
	}
	if mode != "missing" {
		require.NoError(t, writePersistedPeersFile(peersFilePath(f.cfg.DataDir), peers))
	}
}

// A backed state machine can expose its durable marker without permitting skip.
type receivedBoundOnlyFSM struct {
	testStateMachine
	have uint64
}

func (f *receivedBoundOnlyFSM) DurableSnapshotMarker() (uint64, bool, error) {
	return f.have, true, nil
}
func (f *receivedBoundOnlyFSM) SetDurableAppliedIndex(index uint64) error { f.have = index; return nil }

func TestReceivedInstallBoundOnlyMarker(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stop(t)
	f.cfg.StateMachine = &receivedBoundOnlyFSM{have: 2}
	node, err := Open(t.Context(), f.cfg)
	require.ErrorContains(t, err, "exceeds recovered commit 1")
	require.Nil(t, node)
	fsm := &receivedBoundOnlyFSM{have: 1}
	f.cfg.StateMachine = fsm
	node, err = Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.NoError(t, node.Close())
	decision, _, err := decideSkipOutcome(fsm, 1)
	require.NoError(t, err)
	require.Equal(t, coldStartFallbackNotReader, decision)
}

func TestReceivedReclaimReceiptSizeBoundary(t *testing.T) {
	smallReceivedWAL(t)
	for _, size := range []int{receivedRecordLimit, receivedRecordLimit + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := newReceivedCutFixture(t)
			dir := f.cfg.DataDir
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 12, 1)))
			r, image := f.stage(t)
			require.True(t, r.Replace)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			f.stop(t)
			require.NoError(t, r.retireSibling(dir, true))
			require.NoError(t, r.publishReclaim(dir))
			receipt := filepath.Join(dir, r.Sibling+receivedReclaimSuffix)
			info, err := os.Stat(receipt)
			require.NoError(t, err)
			require.NoError(t, os.Remove(receipt))
			r.Peers[2].Address += strings.Repeat("a", size-int(info.Size()))
			record, err := r.encode()
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, receivedPendingName), record, 0600))
			base := filepath.Join(dir, r.Sibling+".retained")
			pin := filepath.Join(dir, "pinned-segment")
			require.NoError(t, os.Link(receivedTestSegment(t, base), pin))
			require.NoError(t, r.retireReplacement(dir))
			require.NoFileExists(t, filepath.Join(dir, receivedPendingName))
			info, err = os.Stat(receipt)
			require.NoError(t, err)
			require.EqualValues(t, size, info.Size())
			require.NoError(t, resumeReceivedReclaims(dir))
			require.DirExists(t, base)
			require.NoError(t, os.Remove(pin))
			require.NoError(t, resumeReceivedReclaims(dir))
			require.NoDirExists(t, base)
			require.NoFileExists(t, receipt)
			require.FileExists(t, receivedTestSegment(t, dir))
		})
	}
}
