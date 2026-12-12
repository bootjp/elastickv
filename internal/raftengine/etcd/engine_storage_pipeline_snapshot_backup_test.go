package etcd

import (
	"crypto/sha256"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type destructiveNormalizationStorage struct {
	etcdstorage.Storage
	path string
	err  error
}

func (s *destructiveNormalizationStorage) SaveSnap(_ *raftpb.Snapshot) error {
	if err := os.WriteFile(s.path, []byte("partial snapshot"), 0o600); err != nil {
		return err
	}
	if err := os.Remove(s.path); err != nil {
		return err
	}
	return s.err
}

func TestPipelineRecoveredSnapshotRestoresPriorFileAfterDestructiveSaveFailure(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	hs := &raftpb.HardState{Term: uint64Ptr(2), Commit: uint64Ptr(3)}
	entries := []*raftpb.Entry{{Index: uint64Ptr(2), Term: uint64Ptr(2)}, {Index: uint64Ptr(3), Term: uint64Ptr(2)}}
	require.NoError(t, e.persist.Save(hs, entries))
	source := raftTestSnapshot(3, 2, []uint64{1, 2}, []byte{0, 0, 0, 0})
	require.NoError(t, e.persist.SaveSnap(&source))
	require.NoError(t, e.persist.Sync())
	path := filepath.Join(e.dataDir, snapDirName, "0000000000000002-0000000000000003.snap")
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	replacement := proto.CloneOf(&source)
	crc, _ := writeFSMFileForTest(t, e.fsmSnapDir, 3, source.Data)
	replacement.Data = encodeSnapshotToken(3, crc)
	failure := errors.New("partial native SaveSnap")
	broken := &destructiveNormalizationStorage{Storage: e.persist, path: path, err: failure}
	require.ErrorIs(t, persistPipelineRecoveredSnapshot(broken,
		&pipelineSnapshotNormalization{path: path, snapshot: replacement}, openTestPipelineRaftFile(t, path, source.Metadata, source.Data)), failure)
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(path + pipelineSnapshotBackupSuffix)
	require.NoError(t, err)
	require.NoError(t, closePersist(e.persist))
	reopened, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: &testStateMachine{}}, nil)
	require.NoError(t, err)
	e.persist = reopened.Persist
	require.Equal(t, source.Data, reopened.LocalSnap.Data)
	require.Equal(t, source.Metadata.GetIndex(), reopened.LocalSnap.Metadata.GetIndex())
	require.Equal(t, source.Metadata.GetTerm(), reopened.LocalSnap.Metadata.GetTerm())
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	_, err = os.Stat(path + pipelineSnapshotBackupSuffix)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestPipelineRecoveredSnapshotKeepsVerifiedTokenAfterCrashBeforeBackupRetirement(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	hs := &raftpb.HardState{Term: uint64Ptr(2), Commit: uint64Ptr(3)}
	entries := []*raftpb.Entry{{Index: uint64Ptr(2), Term: uint64Ptr(2)}, {Index: uint64Ptr(3), Term: uint64Ptr(2)}}
	require.NoError(t, e.persist.Save(hs, entries))
	source := raftTestSnapshot(3, 2, []uint64{1, 2}, []byte{0, 0, 0, 0})
	require.NoError(t, e.persist.SaveSnap(&source))
	require.NoError(t, e.persist.Sync())
	path := filepath.Join(e.dataDir, snapDirName, "0000000000000002-0000000000000003.snap")
	require.NoError(t, os.Rename(path, path+pipelineSnapshotBackupSuffix))
	require.NoError(t, syncDir(filepath.Dir(path)))
	replacement := proto.CloneOf(&source)
	crc, _ := writeFSMFileForTest(t, e.fsmSnapDir, 3, source.Data)
	replacement.Data = encodeSnapshotToken(3, crc)
	require.NoError(t, e.persist.SaveSnap(replacement))
	require.NoError(t, e.persist.Sync())
	require.NoError(t, closePersist(e.persist))
	reopened, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: &testStateMachine{}}, nil)
	require.NoError(t, err)
	e.persist = reopened.Persist
	require.Equal(t, replacement.Data, reopened.LocalSnap.Data)
	require.Equal(t, source.Metadata.GetIndex(), reopened.LocalSnap.Metadata.GetIndex())
	require.Equal(t, source.Metadata.GetTerm(), reopened.LocalSnap.Metadata.GetTerm())
	_, err = os.Stat(path + pipelineSnapshotBackupSuffix)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestPipelineSnapshotBackupRejectsCorruptionBeforeReplacement(t *testing.T) {
	dir, path := ordinaryBackupFixture(t)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path+pipelineSnapshotBackupSuffix, []byte("partial backup"), 0o600))
	require.Error(t, recoverPipelineSnapshotBackups(dir, nil, nil, nil))
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestNormalizationRestartAfterEmptyDescriptor(t *testing.T) {
	for _, mode := range []string{"empty", "empty-hardlink", "empty-symlink", "conflict", "token-hardlink", "missing-body"} {
		t.Run(mode, func(t *testing.T) {
			dir, path := ordinaryBackupFixture(t)
			source, err := os.ReadFile(path)
			require.NoError(t, err)
			s, err := snap.Read(zap.NewNop(), path)
			require.NoError(t, err)
			backup := path + pipelineSnapshotBackupSuffix
			require.NoError(t, os.Rename(path, backup))
			require.NoError(t, syncDir(dir))
			leaveNormalizationDestination(t, dir, path, mode, s)
			initial, err := os.Lstat(path)
			require.NoError(t, err)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(OpenConfig{DataDir: filepath.Dir(dir)})
				if p != nil {
					require.NoError(t, p.Close())
				}
				if mode == "empty" {
					require.NoError(t, err)
					require.Equal(t, snapshotIndex(s), p.CommitIndex())
					require.True(t, proto.Equal(s, &p.selected.snapshot))
					got, err := os.ReadFile(path)
					require.NoError(t, err)
					require.Equal(t, source, got)
					require.NoFileExists(t, backup)
				} else {
					require.Error(t, err)
					current, err := os.Lstat(path)
					require.NoError(t, err)
					require.True(t, os.SameFile(initial, current))
					got, err := os.ReadFile(backup)
					require.NoError(t, err)
					require.Equal(t, source, got)
				}
			}
		})
	}
}

func TestNormalizationTokenPublicationPreservesOccupiedName(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	crc, _ := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
	path := filepath.Join(f.cfg.DataDir, snapDirName, formatSnapName(2, 10))
	require.NoError(t, os.Rename(path, path+pipelineSnapshotBackupSuffix))
	other := filepath.Join(t.TempDir(), "occupied")
	content := []byte("unowned descriptor")
	require.NoError(t, os.WriteFile(other, content, 0600))
	require.NoError(t, os.Link(other, path))
	token := proto.CloneOf(f.snapshot)
	token.Data = encodeSnapshotToken(10, crc)
	require.Error(t, f.e.persist.SaveSnap(token))
	got, err := os.ReadFile(other)
	require.NoError(t, err)
	require.Equal(t, content, got)
	require.FileExists(t, path+pipelineSnapshotBackupSuffix)
}

func leaveNormalizationDestination(t *testing.T, dir, path, mode string, s *raftpb.Snapshot) {
	t.Helper()
	other := filepath.Join(t.TempDir(), "other")
	switch mode {
	case "conflict":
		s.Data = []byte("other inline descriptor")
		require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(s))
	case "token-hardlink":
		s.Data = encodeSnapshotToken(snapshotIndex(s), crc32.Checksum(s.Data, crc32cTable))
		require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(s))
		require.NoError(t, os.Link(path, other))
	case "empty-hardlink", "empty-symlink":
		require.NoError(t, os.WriteFile(other, nil, 0600))
		if mode == "empty-hardlink" {
			require.NoError(t, os.Link(other, path))
		} else {
			require.NoError(t, os.Symlink(other, path))
		}
	default:
		// Crash after the legacy SaveSnap creates the name, before its write.
		require.NoError(t, os.WriteFile(path, nil, 0600))
		if mode == "missing-body" {
			require.NoError(t, os.Remove(fsmSnapPath(filepath.Join(filepath.Dir(dir), fsmSnapDirName), snapshotIndex(s))))
		}
	}
}

func TestPipelineRecoveredSnapshotRejectsSameCutBodySwap(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	source := raftTestSnapshot(3, 2, []uint64{1, 2}, []byte{0, 0, 0, 0})
	require.NoError(t, e.persist.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(3)}, []*raftpb.Entry{
		{Index: proto.Uint64(2), Term: proto.Uint64(2)}, {Index: proto.Uint64(3), Term: proto.Uint64(2)},
	}))
	require.NoError(t, e.persist.SaveSnap(&source))
	require.NoError(t, e.persist.Sync())
	env := pipelineConfigurationEnvironment{dataDir: e.dataDir, fsmSnapDir: e.fsmSnapDir}
	n, err := e.newPipelineNormalization(&source, env, nil, true)
	require.NoError(t, err)
	defer e.retirePipelineNormalization(n)
	dir := filepath.Dir(n.path)
	require.NoError(t, os.Rename(dir, dir+".selected"))
	require.NoError(t, os.Mkdir(dir, 0700))
	other := proto.CloneOf(&source)
	other.Data = []byte{0, 0, 0, 1}
	require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(other))
	// Restore A after opening B, before copying or reserving any name.
	descriptor, err := openPipelineRaftFile(n.path, n.snapshot.Metadata, n.digest)
	require.NoError(t, err)
	require.NoError(t, os.Rename(dir, dir+".substitute"))
	require.NoError(t, os.Rename(dir+".selected", dir))
	require.ErrorIs(t, writePipelineNormalizedSnapshot(n, descriptor), errInvalidStorageWork)
	require.NoError(t, descriptor.Close())
	require.Empty(t, n.snapshot.Data)
	require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, n.index))
	require.NoFileExists(t, n.path+pipelineSnapshotBackupSuffix)

	// Conversely, if A was streamed but B occupies the name before backup
	// reservation, the normalizer must neither move B nor save the token.
	descriptor, err = openPipelineRaftFile(n.path, n.snapshot.Metadata, n.digest)
	require.NoError(t, err)
	require.NoError(t, writePipelineNormalizedSnapshot(n, descriptor))
	otherPath := filepath.Join(dir+".substitute", filepath.Base(n.path))
	require.NoError(t, os.Rename(n.path, n.path+".selected"))
	require.NoError(t, os.Rename(otherPath, n.path))
	require.ErrorIs(t, persistPipelineRecoveredSnapshot(e.persist, n, descriptor), errInvalidStorageWork)
	require.NoError(t, descriptor.Close())
	got, err := snap.Read(zap.NewNop(), n.path)
	require.NoError(t, err)
	require.True(t, proto.Equal(other, got))
	require.NoFileExists(t, n.path+pipelineSnapshotBackupSuffix)
	require.NoError(t, os.Rename(n.path, otherPath))
	require.NoError(t, os.Rename(n.path+".selected", n.path))
	require.NoError(t, closePersist(e.persist))
	reopened, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: &testStateMachine{}}, nil)
	require.NoError(t, err)
	e.persist = reopened.Persist
	require.Equal(t, source.Data, reopened.LocalSnap.Data)
	require.True(t, proto.Equal(raftpb.EnsureSnapshotMetadata(source.Metadata), raftpb.EnsureSnapshotMetadata(reopened.LocalSnap.Metadata)))
}

func TestPipelineRecoveredSnapshotPreservesSubstitutedBackup(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	source := raftTestSnapshot(3, 2, []uint64{1, 2}, []byte{0, 0, 0, 0})
	require.NoError(t, e.persist.SaveSnap(&source))
	env := pipelineConfigurationEnvironment{dataDir: e.dataDir, fsmSnapDir: e.fsmSnapDir}
	n, err := e.newPipelineNormalization(&source, env, nil, true)
	require.NoError(t, err)
	defer e.retirePipelineNormalization(n)
	backup := n.path + pipelineSnapshotBackupSuffix
	saver := &snapshotPhaseCallbackStorage{Storage: e.persist, beforeSave: func(*raftpb.Snapshot) error {
		require.NoError(t, os.Rename(backup, backup+".original"))
		// Identical bytes under a different inode still belong to someone else.
		body, err := os.ReadFile(backup + ".original")
		require.NoError(t, err)
		return os.WriteFile(backup, body, 0600)
	}}
	require.ErrorIs(t, normalizePipelineSnapshot(saver, n), errInvalidStorageWork)
	require.FileExists(t, backup)
	require.FileExists(t, backup+".original")
}

func TestNormalizationBackupRequiresCurrentCheckpointBeforeRepair(t *testing.T) {
	smallReceivedWAL(t)
	for _, destination := range []string{"missing", "empty", "token"} {
		t.Run(destination, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			old := proto.CloneOf(f.snapshot)
			old.Data = []byte("previous body at the same cut")
			require.NoError(t, f.e.persist.SaveSnap(old))
			require.NoError(t, f.e.persist.Save(f.state, nil))
			// Emulate a WAL written by a version that allowed rebinding a cut.
			storage, ok := f.e.persist.(*nativeRaftStorage)
			require.True(t, ok)
			require.NoError(t, storage.writeRaftSnapshotMarker(f.snapshot))
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(11, 11, 2)))
			f.stop(t)

			dir := filepath.Join(f.cfg.DataDir, snapDirName)
			path := filepath.Join(dir, raftSnapshotFileName(old))
			backup := path + pipelineSnapshotBackupSuffix
			segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
			truncateInsideLastRecord(t, segment)
			walBefore, err := os.ReadFile(segment)
			require.NoError(t, err)

			// Every file agrees with the earlier marker. Only the last intact
			// marker distinguishes this set from a valid normalization crash.
			stageNormalizationCrash(t, f, old, destination)
			before := normalizationDiskImage(t, f.cfg.DataDir)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.ErrorContains(t, err, "descriptor body differs from WAL checkpoint")
				require.Nil(t, p)
				require.Equal(t, before, normalizationDiskImage(t, f.cfg.DataDir))
			}

			want := stageNormalizationCrash(t, f, f.snapshot, destination)
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, &p.selected.snapshot))
			require.NoError(t, p.Close())
			require.NoFileExists(t, backup)
			broken, err := os.ReadFile(segment + ".broken")
			require.NoError(t, err)
			require.Equal(t, walBefore, broken)
		})
	}
}

func TestNormalizationBackupPublishesThroughVerifiedDirectory(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"missing", "empty", "token"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			require.NoError(t, f.e.persist.Save(f.state, nil))
			f.stop(t)
			want := stageNormalizationCrash(t, f, f.snapshot, mode)
			dir := filepath.Join(f.cfg.DataDir, snapDirName)
			walDir := filepath.Join(f.cfg.DataDir, walDirName)
			walBefore := normalizationDiskImage(t, walDir)
			fsmBefore := normalizationDiskImage(t, f.e.fsmSnapDir)

			root, err := openOwnedRaftDirectory(dir)
			require.NoError(t, err)
			defer root.Close()
			record, torn, err := ordinaryWALSelection(walDir, nil)
			require.NoError(t, err)
			require.False(t, torn)
			name := raftSnapshotFileName(f.snapshot)
			backup := name + pipelineSnapshotBackupSuffix
			source, destination, err := verifySelectedBackup(root, name, record, nil, nil)
			require.NoError(t, err)
			require.NoError(t, (checkpointDirectory{root}).verify())

			// Swap after the last pre-publication directory check. A pathname
			// rename would consume the replacement's backup instead.
			replaceCheckpointDirectory(t, dir, backup)
			foreign := proto.CloneOf(f.snapshot)
			foreign.Data = []byte("unrelated normalization")
			require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(foreign))
			require.NoError(t, os.Rename(filepath.Join(dir, name), filepath.Join(dir, backup)))
			foreignBefore := normalizationDiskImage(t, dir)
			require.ErrorContains(t, publishVerifiedBackup(root, name, source, destination), "checkpoint directory changed")
			require.Equal(t, foreignBefore, normalizationDiskImage(t, dir))
			require.Equal(t, walBefore, normalizationDiskImage(t, walDir))
			require.Equal(t, fsmBefore, normalizationDiskImage(t, f.e.fsmSnapDir))

			got, err := snap.Read(zap.NewNop(), filepath.Join(dir+".original", name))
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got))
			if mode == "token" {
				require.FileExists(t, filepath.Join(dir+".original", backup))
			} else {
				require.NoFileExists(t, filepath.Join(dir+".original", backup))
			}
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.Error(t, err)
			require.Nil(t, p)
			require.Equal(t, foreignBefore, normalizationDiskImage(t, dir))

			require.NoError(t, os.Rename(dir, dir+".foreign"))
			require.NoError(t, os.Rename(dir+".original", dir))
			p, err = PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			defer p.Close()
			require.True(t, proto.Equal(want, &p.selected.snapshot))
			require.Equal(t, f.state.GetCommit(), p.CommitIndex())
		})
	}
}

func stageNormalizationCrash(t *testing.T, f *receivedCutFixture, source *raftpb.Snapshot, destination string) *raftpb.Snapshot {
	t.Helper()
	dir := filepath.Join(f.cfg.DataDir, snapDirName)
	path := filepath.Join(dir, raftSnapshotFileName(source))
	require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(source))
	require.NoError(t, os.Rename(path, path+pipelineSnapshotBackupSuffix))
	crc, _ := writeFSMFileForTest(t, f.e.fsmSnapDir, snapshotIndex(source), source.Data)
	want := proto.CloneOf(source)
	switch destination {
	case "empty":
		require.NoError(t, os.WriteFile(path, nil, 0600))
	case "token":
		want.Data = encodeSnapshotToken(snapshotIndex(source), crc)
		require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(want))
	}
	return want
}

func normalizationDiskImage(t *testing.T, dir string) map[string][sha256.Size]byte {
	t.Helper()
	files := make(map[string][sha256.Size]byte)
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := os.ReadFile(path)
		if err == nil {
			files[path] = sha256.Sum256(body)
		}
		return err
	}))
	return files
}
