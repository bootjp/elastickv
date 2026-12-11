package etcd

import (
	"hash/crc32"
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
		&pipelineSnapshotNormalization{path: path, snapshot: replacement}), failure)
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
