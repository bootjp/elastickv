package etcd

import (
	"crypto/sha256"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap/snappb"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const pipelineSnapshotBackupSuffix = ".normalize-backup"

// Native SaveSnap writes and may remove the final .snap pathname on failure.
// Keep the prior selected snapshot at a durable alternate pathname until the
// replacement and its WAL record are durable. Startup verifies any leftover
// backup against the selected cut before orphan cleanup.
func persistPipelineRecoveredSnapshot(persist interface{ SaveSnap(*raftpb.Snapshot) error }, n *pipelineSnapshotNormalization) error {
	if n == nil || n.snapshot == nil || n.path == "" {
		return errors.WithStack(errInvalidStorageWork)
	}
	root, err := openOwnedRaftDirectory(filepath.Dir(n.path))
	if err != nil {
		return err
	}
	defer root.Close()
	backup, err := reservePipelineSnapshotBackup(root, filepath.Base(n.path))
	if err != nil {
		return err
	}
	if err := persist.SaveSnap(n.snapshot); err != nil {
		return errors.WithStack(err)
	}
	if err := syncRaftDirectoryRoot(root); err != nil {
		return err
	}
	if err := root.Remove(backup); err != nil {
		return errors.WithStack(err)
	}
	return syncRaftDirectoryRoot(root)
}

// A normalization has moved the inline descriptor aside. Publish a synced
// etcd snapshot envelope into the vacant name before appending the WAL record.
// Interrupted temporary files are never candidates for snapshot selection.
func stageNormalizedToken(path string, snapshot *raftpb.Snapshot) error {
	data, err := proto.Marshal(snapshot)
	if err != nil {
		return errors.WithStack(err)
	}
	envelope := &snappb.Snapshot{Data: data, Crc: proto.Uint32(crc32.Checksum(data, crc32cTable))}
	data, err = proto.Marshal(envelope)
	if err != nil {
		return errors.WithStack(err)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".normalize-token-*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return renameDirNoReplace(file.Name(), path)
}

func reservePipelineSnapshotBackup(root *os.Root, name string) (string, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return "", errors.WithStack(err)
	}
	if !validPipelineSnapshotName(name) || !info.Mode().IsRegular() || namespacePreallocationUnlinked(info) != nil {
		return "", errors.Wrapf(errInvalidStorageWork, "invalid normalization source %q", name)
	}
	backup := name + pipelineSnapshotBackupSuffix
	if _, err := root.Lstat(backup); err == nil {
		return "", errors.Wrap(errInvalidStorageWork, "snapshot normalization backup already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", errors.WithStack(err)
	}
	if err := renameDirNoReplace(filepath.Join(root.Name(), name), filepath.Join(root.Name(), backup)); err != nil {
		return "", errors.WithStack(err)
	}
	return backup, syncRaftDirectoryRoot(root)
}

// The legacy normalizer writes and syncs the external body before moving the
// selected inline descriptor. A pending install also binds the exact descriptor.
func recoverPipelineSnapshotBackups(dir string, identity *WALIdentity, pending *receivedRecord, image *baselineWALImage) error {
	root, err := openOwnedRaftDirectory(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	backup, err := normalizationBackupName(root)
	if err != nil || backup == "" {
		return err
	}
	walDir := filepath.Join(filepath.Dir(dir), walDirName)
	record, torn, err := backupWALSelection(walDir, identity, image)
	if err != nil {
		return err
	}
	name := formatSnapName(record.GetTerm(), record.GetIndex())
	if record.GetIndex() == 0 || backup != name+pipelineSnapshotBackupSuffix {
		return errors.Wrap(errInvalidStorageWork, "backup does not belong to selected WAL cut")
	}
	destination, err := verifySelectedBackup(root, name, record, pending, pending.selectedCut(image))
	if err != nil {
		return err
	}
	if torn {
		if err := repairBackupWAL(walDir, identity, record); err != nil {
			return err
		}
	}
	return publishVerifiedBackup(root, name, destination)
}

func backupWALSelection(dir string, identity *WALIdentity, image *baselineWALImage) (*walpb.Snapshot, bool, error) {
	if image == nil {
		record, torn, err := ordinaryWALSelection(dir, identity)
		if err != nil {
			return nil, false, errors.Join(errInvalidStorageWork, err)
		}
		return record, torn, nil
	}
	if err := verifyWALIdentity(image.metadata, identity); err != nil {
		return nil, false, err
	}
	return latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit()), false, nil
}

// Repair once, retaining both descriptor names until the clean WAL again
// selects the cut whose descriptor and payload were verified.
func repairBackupWAL(dir string, identity *WALIdentity, expected *walpb.Snapshot) error {
	if !wal.Repair(zap.NewNop(), dir) {
		return errors.New("normalization WAL tail unrepairable")
	}
	record, torn, err := ordinaryWALSelection(dir, identity)
	if err != nil {
		return err
	}
	if torn || !proto.Equal(record, expected) {
		return errors.New("repaired normalization WAL selection differs")
	}
	return baselineSyncDirectory(dir)
}

func refuseUnboundSnapshotBackup(dir string) error {
	root, err := openOwnedRaftDirectory(filepath.Join(dir, snapDirName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	name, err := normalizationBackupName(root)
	if name != "" {
		return errors.Wrap(errInvalidStorageWork, "normalization backup without WAL")
	}
	return err
}

func normalizationBackupName(root *os.Root) (string, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return "", errors.WithStack(err)
	}
	var name string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), pipelineSnapshotBackupSuffix) {
			if name != "" {
				return "", errors.Wrap(errInvalidStorageWork, "multiple normalization backups")
			}
			name = entry.Name()
		}
	}
	return name, nil
}

func verifySelectedBackup(root *os.Root, name string, record *walpb.Snapshot, pending *receivedRecord, cut *receivedCut) (os.FileInfo, error) {
	path := filepath.Join(root.Name(), name)
	backup := path + pipelineSnapshotBackupSuffix
	info, err := os.Lstat(backup)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || namespacePreallocationUnlinked(info) != nil {
		return nil, errors.Wrap(errInvalidStorageWork, "unowned snapshot normalization backup")
	}
	s, err := readReceivedWALDescriptor(backup, record.GetTerm(), record.GetIndex(), record.ConfState)
	if err != nil {
		return nil, err
	}
	if err := validateSnapshotFields(s); err != nil {
		return nil, err
	}
	fsmDir := filepath.Join(filepath.Dir(root.Name()), fsmSnapDirName)
	if err := verifyBackupBody(fsmDir, s, pending, cut); err != nil {
		return nil, err
	}
	if err := verifySelectedPath(backup, info); err != nil {
		return nil, err
	}
	return verifyBackupDestination(path, s, record, cut)
}

func verifyBackupDestination(path string, s *raftpb.Snapshot, record *walpb.Snapshot, cut *receivedCut) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || namespacePreallocationUnlinked(info) != nil {
		return nil, errors.Wrap(errInvalidStorageWork, "unowned normalization destination")
	}
	if cut != nil {
		return nil, errors.New("ambiguous pending normalization names")
	}
	if info.Size() == 0 {
		// Legacy SaveSnap created the selected name before writing the token.
		// The caller already verified the inline backup and its external body.
		return info, nil
	}
	return info, verifyNormalizedToken(path, s, record)
}

func verifyNormalizedToken(path string, original *raftpb.Snapshot, record *walpb.Snapshot) error {
	canonical, err := readReceivedWALDescriptor(path, record.GetTerm(), record.GetIndex(), record.ConfState)
	if err != nil {
		return err
	}
	token, err := snapshotTokenForMetadata(canonical)
	if err != nil || token.CRC32C != crc32.Checksum(original.Data, crc32cTable) {
		return errors.Join(errInvalidStorageWork, err)
	}
	canonical.Data = original.Data
	if !proto.Equal(original, canonical) {
		return errors.WithStack(errInvalidStorageWork)
	}
	return nil
}

func publishVerifiedBackup(root *os.Root, name string, destination os.FileInfo) error {
	path := filepath.Join(root.Name(), name)
	if destination == nil {
		if err := renameDirNoReplace(path+pipelineSnapshotBackupSuffix, path); err != nil {
			return err
		}
		return syncRaftDirectoryRoot(root)
	}
	if err := verifyNormalizationDestination(root, name, destination); err != nil {
		return err
	}
	if destination.Size() == 0 {
		if err := root.Rename(name+pipelineSnapshotBackupSuffix, name); err != nil {
			return errors.WithStack(err)
		}
		return syncRaftDirectoryRoot(root)
	}
	if err := baselineSyncFile(path); err != nil {
		return err
	}
	if err := syncRaftDirectoryRoot(root); err != nil {
		return err
	}
	if err := root.Remove(name + pipelineSnapshotBackupSuffix); err != nil {
		return errors.WithStack(err)
	}
	return syncRaftDirectoryRoot(root)
}

func verifyNormalizationDestination(root *os.Root, name string, expected os.FileInfo) error {
	current, err := root.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(expected, current) || current.Size() != expected.Size() {
		return errors.Wrap(errInvalidStorageWork, "normalization destination changed")
	}
	return namespacePreallocationUnlinked(current)
}

func verifyBackupBody(fsmDir string, s *raftpb.Snapshot, pending *receivedRecord, expected *receivedCut) error {
	if expected == nil || isSnapshotToken(s.Data) {
		if _, err := selectedDirectory(fsmDir); err != nil {
			return err
		}
	}
	if expected != nil {
		return verifyPendingBody(fsmDir, s, pending, expected)
	}
	if isSnapshotToken(s.Data) {
		return errors.Wrap(errInvalidStorageWork, "ordinary normalization source must be inline")
	}
	p, err := pinReceivedFile(fsmSnapPath(fsmDir, snapshotIndex(s)), crc32.Checksum(s.Data, crc32cTable))
	if err != nil {
		return err
	}
	if p.digest != sha256.Sum256(s.Data) {
		return errors.Join(errInvalidStorageWork, p.close())
	}
	return p.close()
}

func verifyPendingBody(fsmDir string, s *raftpb.Snapshot, r *receivedRecord, expected *receivedCut) error {
	got, err := cutOf(s)
	if err != nil || got != *expected {
		return errors.Join(errInvalidStorageWork, err)
	}
	p, err := pinReceivedPayload(fsmDir, s)
	if err != nil {
		return err
	}
	if got == r.After {
		return errors.Join(r.checkPayload(p), p.close())
	}
	return p.close()
}

func validPipelineSnapshotName(name string) bool {
	if len(name) != 16+1+16+len(".snap") || name[16] != '-' || !strings.HasSuffix(name, ".snap") {
		return false
	}
	if _, err := strconv.ParseUint(name[:16], 16, 64); err != nil {
		return false
	}
	_, err := strconv.ParseUint(name[17:33], 16, 64)
	return err == nil
}
