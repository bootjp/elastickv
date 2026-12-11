package etcd

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestOrdinaryOpenRequiresLatestWALDescriptor(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"missing", "unreadable"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			// This uncommitted history is superseded by an incoming snapshot at 10.
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 10, 1)))
			r, image := f.stage(t)
			require.False(t, r.Replace)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			require.NoError(t, r.retire(f.cfg.DataDir))
			f.stop(t)
			path := filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor)
			original, err := os.ReadFile(path)
			require.NoError(t, err)
			if mode == "missing" {
				require.NoError(t, os.Remove(path))
			} else {
				require.NoError(t, os.WriteFile(path, []byte("bad"), 0600))
			}
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			if p != nil {
				require.NoError(t, p.Close())
			}
			require.Error(t, err)
			require.NoFileExists(t, path+".broken")
			require.NoError(t, os.WriteFile(path, original, 0600))
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.EqualValues(t, 10, p.SnapshotIndex())
			require.Empty(t, p.selected.entries)
			require.NoError(t, p.Close())
		})
	}
}

func TestAbandonedSnapshotRecordAcrossSecondCrash(t *testing.T) {
	smallReceivedWAL(t)
	if dir := os.Getenv("EKV_TEST_PREDECESSOR_ROOT"); dir != "" {
		root, err := baselineLockDirectory(dir)
		require.NoError(t, err)
		cfg := OpenConfig{DataDir: dir, NodeID: 1, LocalID: "1", LocalAddress: "127.0.0.1:7001"}
		_, err = preparePinnedReceivedWithSync(cfg, root, func(*os.File) error {
			// Canonical predecessor reopened, pending not yet retired.
			os.Exit(receivedCrashExit)
			return nil
		})
		t.Fatalf("missed crash point: %v", err)
	}
	for _, mode := range []string{"inline", "token"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			old := nativeReceivedEntries(2, 8, 1)
			require.NoError(t, f.e.persist.Save(nil, old))
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(5, 6, 2)))
			if mode == "token" {
				crc, _ := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
				f.snapshot.Data = encodeSnapshotToken(10, crc)
			}
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			exe, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestAbandonedSnapshotRecordAcrossSecondCrash$")
			cmd.Env = []string{"EKV_TEST_PREDECESSOR_ROOT=" + f.cfg.DataDir}
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, receivedCrashExit, exit.ExitCode(), "%s", out)
			require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			img, err := readRuntimeNamespaceWAL(filepath.Join(f.cfg.DataDir, walDirName))
			require.NoError(t, err)
			require.NoError(t, r.verifyBefore(img))
			for _, rec := range img.snapshots {
				require.NotEqual(t, r.After.Index, rec.GetIndex())
			}
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.EqualValues(t, 1, p.SnapshotIndex())
			require.Len(t, p.selected.entries, 5)
			next := nativeReceivedEntries(7, 11, 3)
			require.NoError(t, p.selected.w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(11)}, next))
			require.NoError(t, p.Close())
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.EqualValues(t, 1, p.SnapshotIndex())
			require.EqualValues(t, 11, p.CommitIndex())
			require.True(t, proto.Equal(next[3], &p.selected.entries[8]))
			require.NoError(t, p.Close())
		})
	}
}

func TestPendingOpenRecoversOnlyBoundNormalizationBackup(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"inline", "token", "foreign", "bad-payload", "symlink"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			if mode == "token" || mode == "bad-payload" {
				crc, _ := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
				f.snapshot.Data = encodeSnapshotToken(10, crc)
			}
			r, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			f.stop(t)
			path := filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor)
			backup := path + pipelineSnapshotBackupSuffix
			require.NoError(t, os.Rename(path, backup))
			switch mode {
			case "foreign":
				different := proto.CloneOf(f.snapshot)
				different.Data = []byte("unrelated")
				require.NoError(t, snap.New(zap.NewNop(), filepath.Dir(path)).SaveSnap(different))
				require.NoError(t, os.Rename(path, backup))
			case "bad-payload":
				require.NoError(t, os.Remove(fsmSnapPath(f.e.fsmSnapDir, 10)))
			case "symlink":
				require.NoError(t, os.Rename(backup, backup+".unowned"))
				require.NoError(t, os.Symlink(backup+".unowned", backup))
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode != "inline" && mode != "token" {
					require.Error(t, err)
					require.NoFileExists(t, path)
					require.FileExists(t, backup)
					continue
				}
				require.NoError(t, err)
				require.True(t, p.Pending())
				require.EqualValues(t, 10, p.SnapshotIndex())
				require.NoError(t, p.Close())
				require.NoFileExists(t, backup)
			}
		})
	}
}

func TestOrdinaryOpenPreservesConflictingNormalizationNames(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	require.NoError(t, r.retire(f.cfg.DataDir))
	f.stop(t)
	path := filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor)
	backup := path + pipelineSnapshotBackupSuffix
	require.NoError(t, os.Rename(path, backup))
	conflict := proto.CloneOf(f.snapshot)
	conflict.Data = []byte("divergent")
	require.NoError(t, snap.New(zap.NewNop(), filepath.Dir(path)).SaveSnap(conflict))
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	if p != nil {
		require.NoError(t, p.Close())
	}
	require.Error(t, err)
	require.FileExists(t, backup)
	got, err := snap.Read(zap.NewNop(), path)
	require.NoError(t, err)
	require.True(t, proto.Equal(conflict, got))
}

func TestLocalCheckpointDirectoryFailurePreservesPreviousCut(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	walDir := filepath.Join(f.cfg.DataDir, walDirName)
	snapDir := filepath.Join(f.cfg.DataDir, snapDirName)
	entries := nativeReceivedEntries(2, 5, 2)
	for _, e := range entries {
		e.Data = make([]byte, 48<<10)
		require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: e.Term, Commit: e.Index}, []*raftpb.Entry{e}))
	}
	require.NoError(t, f.e.storage.Append(entries))
	require.NoError(t, f.e.persistLocalSnapshot(snapshotRequest{index: 3, snapshot: &testSnapshot{data: []byte("prior checkpoint")}}))
	old, err := f.e.storage.Snapshot()
	require.NoError(t, err)
	before := listWALFiles(t, walDir)
	require.Greater(t, len(before), 2)
	f.e.maxWALFiles = 1
	// The upstream snapshot writer can sync the file through this link. The
	// owned snapshot directory itself cannot be synced at its canonical name.
	require.NoError(t, os.Rename(snapDir, snapDir+".original"))
	require.NoError(t, os.Symlink(snapDir+".original", snapDir))
	err = f.e.persistLocalSnapshot(snapshotRequest{index: 5, snapshot: &testSnapshot{data: []byte("new checkpoint")}})
	require.Error(t, err)
	require.Equal(t, before, listWALFiles(t, walDir))
	require.FileExists(t, filepath.Join(snapDir, formatSnapName(1, 1)))
	require.FileExists(t, fsmSnapPath(f.e.fsmSnapDir, 1))
	got, err := f.e.storage.Snapshot()
	require.NoError(t, err)
	require.True(t, proto.Equal(old, got))
	f.stop(t)
	require.NoError(t, os.Remove(snapDir))
	require.NoError(t, os.Rename(snapDir+".original", snapDir))
	// Model loss of the unsynced new name. Both old descriptor and WAL tail
	// must still suffice after a power loss.
	require.NoError(t, os.Remove(filepath.Join(snapDir, formatSnapName(2, 5))))
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.EqualValues(t, 3, p.SnapshotIndex())
		require.EqualValues(t, 5, p.CommitIndex())
		require.Len(t, p.selected.entries, 2)
		require.NoError(t, p.Close())
	}
}

func TestMissingSelectedPayloadPrecedesWALRepair(t *testing.T) {
	for _, mode := range []string{"ordinary", "pending", "standalone"} {
		t.Run(mode, func(t *testing.T) {
			smallReceivedWAL(t)
			f := newReceivedCutFixture(t)
			crc, file := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
			f.snapshot.Data = encodeSnapshotToken(10, crc)
			r, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			if mode != "pending" {
				require.NoError(t, r.retire(f.cfg.DataDir))
			}
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(11, 11, 2)))
			f.stop(t)
			segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
			truncateInsideLastRecord(t, segment)
			before, err := os.ReadFile(segment)
			require.NoError(t, err)
			require.NoError(t, os.Remove(file))
			for range 2 {
				var err error
				if mode == "standalone" {
					_, err = openDiskState(f.cfg, f.cfg.Peers)
				} else {
					_, err = PrepareReceivedSnapshotOpen(f.cfg)
				}
				require.ErrorIs(t, err, ErrFSMSnapshotNotFound)
				require.NoFileExists(t, segment+".broken")
				after, err := os.ReadFile(segment)
				require.NoError(t, err)
				require.Equal(t, before, after)
			}
		})
	}
}

func TestFreshOpenRefusesNormalizationBackupWithoutWAL(t *testing.T) {
	dir := t.TempDir()
	snapDir := filepath.Join(dir, snapDirName)
	require.NoError(t, os.Mkdir(snapDir, 0700))
	source := raftTestSnapshot(1, 1, []uint64{1}, []byte("old"))
	require.NoError(t, snap.New(zap.NewNop(), snapDir).SaveSnap(&source))
	path := filepath.Join(snapDir, formatSnapName(1, 1))
	require.NoError(t, os.Rename(path, path+pipelineSnapshotBackupSuffix))
	p, err := PrepareReceivedSnapshotOpen(OpenConfig{DataDir: dir, NodeID: 1, LocalID: "1", LocalAddress: "node", Peers: []Peer{{NodeID: 1, ID: "1", Address: "node"}}})
	if p != nil {
		require.NoError(t, p.Close())
	}
	require.Error(t, err)
	require.FileExists(t, path+pipelineSnapshotBackupSuffix)
	require.NoDirExists(t, filepath.Join(dir, walDirName))
}

func ordinaryBackupFixture(t *testing.T) (string, string) {
	t.Helper()
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	require.NoError(t, r.retire(f.cfg.DataDir))
	writeFSMFileForTest(t, f.e.fsmSnapDir, r.After.Index, f.snapshot.Data)
	f.stop(t)
	dir := filepath.Join(f.cfg.DataDir, snapDirName)
	return dir, filepath.Join(dir, r.Descriptor)
}

func TestProtectedNormalizationBackupRequiresWALIdentity(t *testing.T) {
	smallReceivedWAL(t)
	dir := t.TempDir()
	identity := identityFixture()
	identity.PreparationDigest[0] = 1
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	snapDir := filepath.Join(dir, snapDirName)
	source := raftTestSnapshot(3, 2, []uint64{identity.NodeID}, []byte("protected checkpoint"))
	state := persistedState{Snapshot: source, HardState: raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(3)}}
	disk, err := persistBootState(zap.NewNop(), filepath.Join(dir, walDirName), snapDir, fsmDir, nil, state, identity)
	require.NoError(t, err)
	require.NoError(t, disk.Persist.Close())
	require.NoError(t, os.MkdirAll(fsmDir, 0700))
	writeFSMFileForTest(t, fsmDir, 3, source.Data)
	path := filepath.Join(snapDir, formatSnapName(2, 3))
	require.NoError(t, os.Rename(path, path+pipelineSnapshotBackupSuffix))
	wrong := *identity
	wrong.PreparationDigest[0]++
	cfg := OpenConfig{DataDir: dir, NodeID: identity.NodeID, GroupID: identity.Identity.Group, NativeIdentity: &wrong, LocalID: "local", LocalAddress: "node"}
	p, err := PrepareReceivedSnapshotOpen(cfg)
	require.ErrorIs(t, err, ErrWALIdentity)
	require.Nil(t, p)
	require.NoFileExists(t, path)
	require.FileExists(t, path+pipelineSnapshotBackupSuffix)
	cfg.NativeIdentity = identity
	for range 2 {
		p, err = PrepareReceivedSnapshotOpen(cfg)
		require.NoError(t, err)
		require.EqualValues(t, 3, p.SnapshotIndex())
		require.NoError(t, p.Close())
		require.FileExists(t, path)
		require.NoFileExists(t, path+pipelineSnapshotBackupSuffix)
	}
}

func TestCheckpointPurgeKeepsSelectedDescriptorAmongOrphans(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	dir := filepath.Join(f.cfg.DataDir, snapDirName)
	// A descriptor published before its WAL record can survive a failed save.
	// Orphans can sort ahead of the next successfully published local cut.
	for i := uint64(10); i < 13; i++ {
		s := raftTestSnapshot(i, 3, []uint64{1, 2, 3}, []byte("orphan"))
		require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(&s))
	}
	entries := nativeReceivedEntries(2, 5, 2)
	require.NoError(t, f.e.persist.Save(&raftpb.HardState{Commit: proto.Uint64(5), Term: proto.Uint64(2)}, entries))
	require.NoError(t, f.e.storage.Append(entries))
	require.NoError(t, f.e.persistLocalSnapshot(snapshotRequest{index: 5, snapshot: &testSnapshot{data: []byte("selected")}}))
	f.stop(t)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.EqualValues(t, 5, p.SnapshotIndex())
		require.NoError(t, p.Close())
	}
}

func TestOrdinaryOpenRejectsLegacySnapshotAboveCommit(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(5)}, nativeReceivedEntries(2, 10, 2)))
	// Legacy SaveSnap persisted the record without a pending operation.
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	f.stop(t)
	require.NoError(t, os.Remove(filepath.Join(f.cfg.DataDir, snapDirName, formatSnapName(2, 10))))
	segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	before, err := os.ReadFile(segment)
	require.NoError(t, err)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		if p != nil {
			require.NoError(t, p.Close())
		}
		require.ErrorContains(t, err, "above commit")
		after, err := os.ReadFile(segment)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
}

func TestNormalizationBackupWithTornWAL(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"same-cut", "conflicting-token", "missing-body", "uncommitted-cut", "nonfinal-segment", "nonfinal-record", "damaged-length"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			if mode != "uncommitted-cut" {
				require.NoError(t, f.e.persist.Save(f.state, nil))
			}
			crc, body := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
			path := filepath.Join(f.cfg.DataDir, snapDirName, formatSnapName(2, 10))
			backup := path + pipelineSnapshotBackupSuffix
			require.NoError(t, os.Rename(path, backup))
			token := proto.CloneOf(f.snapshot)
			if mode == "conflicting-token" {
				crc++
			}
			token.Data = encodeSnapshotToken(10, crc)
			require.NoError(t, f.e.persist.SaveSnap(token))
			if mode == "nonfinal-record" || mode == "damaged-length" {
				require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(11)}, nativeReceivedEntries(11, 11, 2)))
			}
			f.stop(t)
			walDir := filepath.Join(f.cfg.DataDir, walDirName)
			segment := lastWALFile(t, walDir)
			damageNormalizationRecord(t, segment, mode)
			before, err := os.ReadFile(segment)
			require.NoError(t, err)
			if mode == "missing-body" {
				require.NoError(t, os.Remove(body))
			}
			if mode == "nonfinal-segment" {
				require.NoError(t, os.WriteFile(filepath.Join(walDir, "0000000000000001-000000000000000b.wal"), before, 0600))
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "same-cut" {
					require.NoError(t, err)
					require.EqualValues(t, 10, p.SnapshotIndex())
					require.EqualValues(t, 10, p.CommitIndex())
					require.True(t, proto.Equal(token, &p.selected.snapshot))
					require.NoError(t, p.Close())
					require.NoFileExists(t, backup)
					broken, err := os.ReadFile(segment + ".broken")
					require.NoError(t, err)
					require.Equal(t, before, broken)
					continue
				}
				require.Error(t, err)
				require.Nil(t, p)
				require.FileExists(t, backup)
				after, err := os.ReadFile(segment)
				require.NoError(t, err)
				require.Equal(t, before, after)
				require.NoFileExists(t, segment+".broken")
			}
		})
	}
}

// Damage only the duplicate snapshot frame, leaving the later committed entry
// and HardState intact. Both corruptions look like torn writes to etcd.
func damageNormalizationRecord(t *testing.T, segment, mode string) {
	t.Helper()
	if mode != "nonfinal-record" && mode != "damaged-length" {
		truncateInsideLastRecord(t, segment)
		return
	}
	f, err := os.OpenFile(segment, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	d := wal.NewDecoder(fileutil.NewFileReader(f))
	var start, end int64
	for {
		offset := d.LastOffset()
		rec := &walpb.Record{}
		err := d.Decode(rec)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		switch rec.GetType() {
		case wal.CrcType:
			d.UpdateCRC(rec.GetCrc())
		case wal.SnapshotType:
			start, end = offset, d.LastOffset()
		}
	}
	const lengthBytes = 8
	require.Greater(t, end, start+lengthBytes)
	require.Greater(t, d.LastOffset(), end, "test needs intact records after normalization")
	if mode == "damaged-length" {
		info, err := f.Stat()
		require.NoError(t, err)
		_, err = f.WriteAt(binary.LittleEndian.AppendUint64(nil, uint64(info.Size()+8)), start)
		require.NoError(t, err)
		return
	}
	_, err = f.WriteAt(make([]byte, end-start-lengthBytes), start+lengthBytes)
	require.NoError(t, err)
}

func TestRollbackReusesSyncedCopyAfterCrashBeforeExchange(t *testing.T) {
	smallReceivedWAL(t)
	if mode := os.Getenv("EKV_TEST_ROLLBACK_STAGING"); mode != "" {
		crashRollbackStage(t, mode)
	}
	for _, mode := range []string{"complete", "wrong-hard-state", "incomplete", "empty-after-unlink", "empty-unowned"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			dir := f.cfg.DataDir
			active := filepath.Join(dir, walDirName)
			exe, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestRollbackReusesSyncedCopyAfterCrashBeforeExchange$")
			cmd.Dir = dir
			cmd.Env = []string{"EKV_TEST_ROLLBACK_STAGING=" + mode}
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, receivedCrashExit, exit.ExitCode(), "%s", out)

			stage := filepath.Join(dir, r.Sibling+"-rollback.retained")
			prepared, err := os.Stat(stage)
			require.NoError(t, err)
			original, err := os.Stat(active)
			require.NoError(t, err)
			if mode == "wrong-hard-state" {
				s := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
				w, _, _, err := openAndReadWAL(zap.NewNop(), stage, walSnapshotFor(s))
				require.NoError(t, err)
				require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(1)}, nil))
				require.NoError(t, w.Close())
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if p != nil {
					require.NoError(t, p.Close())
				}
				now, statErr := os.Stat(active)
				require.NoError(t, statErr)
				if mode != "wrong-hard-state" && mode != "empty-unowned" {
					require.NoError(t, err)
					require.Equal(t, r.Before.Index, p.SnapshotIndex())
					if mode == "complete" {
						require.True(t, os.SameFile(prepared, now), "restart allocated a second WAL copy")
					}
					require.NoFileExists(t, stage+".building")
				} else {
					require.Error(t, err)
					require.True(t, os.SameFile(original, now))
					if mode == "empty-unowned" {
						current, err := os.Stat(stage)
						require.NoError(t, err)
						require.True(t, os.SameFile(prepared, current))
					}
					require.FileExists(t, filepath.Join(dir, receivedPendingName))
				}
				copies, err := filepath.Glob(filepath.Join(dir, r.Sibling+"*.retained"))
				require.NoError(t, err)
				require.Equal(t, []string{stage}, copies)
			}
		})
	}
}

func crashRollbackStage(t *testing.T, mode string) {
	t.Helper()
	const dir = "."
	r, err := readReceivedRecord(dir)
	require.NoError(t, err)
	image, err := readRuntimeNamespaceWAL(filepath.Join(dir, walDirName))
	require.NoError(t, err)
	stage := filepath.Join(dir, r.Sibling+"-rollback.retained")
	if mode == "incomplete" || mode == "empty-after-unlink" || mode == "empty-unowned" {
		require.NoError(t, os.Link(receivedPendingName, stage+".building"))
		w, err := wal.Create(zap.NewNop(), stage, image.metadata)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		if mode != "incomplete" {
			files, err := os.ReadDir(stage)
			require.NoError(t, err)
			require.NotEmpty(t, files)
			for _, file := range files {
				require.NoError(t, os.Remove(filepath.Join(stage, file.Name())))
			}
			if mode == "empty-unowned" {
				require.NoError(t, os.Remove(stage+".building"))
			}
		}
	} else {
		require.NoError(t, r.prepareRollbackStage(dir, stage, image))
	}
	require.NoError(t, baselineSyncDirectory(stage))
	require.NoError(t, baselineSyncDirectory(dir))
	os.Exit(receivedCrashExit)
}
