package etcd

import (
	"crypto/sha256"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap/snappb"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const pipelineSnapshotBackupSuffix = ".normalize-backup"

// Normalization reuses the selected snapshot name. Keep its original
// descriptor at a durable alternate pathname until the
// replacement and its WAL record are durable. Startup verifies any leftover
// backup against the selected cut before orphan cleanup.
func persistPipelineRecoveredSnapshot(persist interface{ SaveSnap(*raftpb.Snapshot) error }, n *pipelineSnapshotNormalization, source *pipelineRaftFileSnapshot) error {
	if err := reserveNormalizationDestination(source); err != nil {
		return err
	}
	if err := persist.SaveSnap(n.snapshot); err != nil {
		return errors.WithStack(err)
	}
	if err := syncRaftDirectoryRoot(source.root); err != nil {
		return err
	}
	return retireNormalizationBackup(source, n.snapshot)
}

func reserveNormalizationDestination(source *pipelineRaftFileSnapshot) error {
	root, name := source.root, source.name
	if err := (checkpointDirectory{root}).verify(); err != nil {
		return err
	}
	if err := verifyNormalizationDestination(root, name, source.info); err != nil {
		return err
	}
	backup := name + pipelineSnapshotBackupSuffix
	if err := renameCheckpointNoReplace(root, name, backup); err != nil {
		return errors.WithStack(err)
	}
	if err := syncRaftDirectoryRoot(root); err != nil {
		return err
	}
	return verifyNormalizationDestination(root, backup, source.info)
}

func retireNormalizationBackup(source *pipelineRaftFileSnapshot, expected *raftpb.Snapshot) error {
	root, name := source.root, source.name
	backup := name + pipelineSnapshotBackupSuffix
	// SaveSnap may use a separately owned directory. Confirm that the
	// replacement token is present in the source directory before retirement.
	token, info, err := openNormalizationDescriptor(root, name)
	if err != nil {
		return err
	}
	defer token.Close()
	if err := verifySavedNormalizationToken(token, expected); err != nil {
		return err
	}
	if err := (checkpointDirectory{root}).verify(); err != nil {
		return err
	}
	if err := verifyNormalizationDestination(root, name, info); err != nil {
		return err
	}
	if err := verifyNormalizationDestination(root, backup, source.info); err != nil {
		return err
	}
	if err := root.Remove(backup); err != nil {
		return errors.WithStack(err)
	}
	return syncRaftDirectoryRoot(root)
}

func verifySavedNormalizationToken(file *os.File, expected *raftpb.Snapshot) error {
	span, err := verifiedPipelineRaftFile(file)
	if err != nil {
		return err
	}
	// SaveSnap serialized this bounded token descriptor at the reserved name.
	if span.length != int64(proto.Size(expected)) {
		return errors.Wrap(errInvalidStorageWork, "normalized descriptor size changed")
	}
	wire := make([]byte, int(span.length))
	if _, err := file.ReadAt(wire, span.offset); err != nil {
		return errors.WithStack(err)
	}
	actual := &raftpb.Snapshot{}
	if err := proto.Unmarshal(wire, actual); err != nil {
		return errors.WithStack(err)
	}
	if !proto.Equal(actual, expected) {
		return errors.Wrap(errInvalidStorageWork, "normalized descriptor changed")
	}
	return nil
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
	if err != nil {
		return err
	}
	if backup == "" {
		return (checkpointDirectory{root}).verify()
	}
	return recoverSelectedBackup(root, backup, identity, pending, image)
}

func recoverSelectedBackup(root *os.Root, backup string, identity *WALIdentity, pending *receivedRecord, image *baselineWALImage) error {
	walDir := filepath.Join(filepath.Dir(root.Name()), walDirName)
	record, torn, err := backupWALSelection(walDir, identity, image)
	if err != nil {
		return err
	}
	name := formatSnapName(record.GetTerm(), record.GetIndex())
	if record.GetIndex() == 0 || backup != name+pipelineSnapshotBackupSuffix {
		return errors.Wrap(errInvalidStorageWork, "backup does not belong to selected WAL cut")
	}
	source, destination, err := verifySelectedBackup(root, name, record, pending, pending.selectedCut(image))
	if err != nil {
		return err
	}
	if err := (checkpointDirectory{root}).verify(); err != nil {
		return err
	}
	if torn {
		if err := repairVerifiedBackupWAL(root, backup, source, walDir, identity, record); err != nil {
			return err
		}
	}
	return publishVerifiedBackup(root, name, source, destination)
}

func repairVerifiedBackupWAL(root *os.Root, backup string, source os.FileInfo, walDir string, identity *WALIdentity, record *walpb.Snapshot) error {
	if err := verifyNormalizationDestination(root, backup, source); err != nil {
		return err
	}
	return repairBackupWAL(walDir, identity, record)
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

func verifySelectedBackup(root *os.Root, name string, record *walpb.Snapshot, pending *receivedRecord, cut *receivedCut) (_, _ os.FileInfo, result error) {
	file, info, err := openNormalizationDescriptor(root, name+pipelineSnapshotBackupSuffix)
	if err != nil {
		return nil, nil, err
	}
	defer func() { result = errors.Join(result, file.Close()) }()
	s, err := readNormalizationDescriptor(file, record)
	if err != nil {
		return nil, nil, err
	}
	if err := validateSnapshotFields(s); err != nil {
		return nil, nil, err
	}
	fsmDir := filepath.Join(filepath.Dir(root.Name()), fsmSnapDirName)
	if err := verifyBackupBody(fsmDir, s, pending, cut); err != nil {
		return nil, nil, err
	}
	destination, err := verifyBackupDestination(root, name, s, record, cut)
	return info, destination, err
}

func verifyBackupDestination(root *os.Root, name string, s *raftpb.Snapshot, record *walpb.Snapshot, cut *receivedCut) (_ os.FileInfo, result error) {
	file, info, err := openNormalizationDescriptor(root, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, verifyCheckpointBody(root.Name(), s, record)
	}
	if err != nil {
		return nil, err
	}
	defer func() { result = errors.Join(result, file.Close()) }()
	if cut != nil {
		return nil, errors.New("ambiguous pending normalization names")
	}
	if info.Size() == 0 {
		// Legacy SaveSnap created the selected name before writing the token.
		// The caller already verified the inline backup and its external body.
		return info, verifyCheckpointBody(root.Name(), s, record)
	}
	if err := verifyNormalizedToken(root.Name(), file, s, record); err != nil {
		return nil, err
	}
	return info, errors.WithStack(file.Sync())
}

// Decode the bytes read from the pinned descriptor with the same envelope
// checks as etcd's pathname-based snapshot reader.
func readNormalizationDescriptor(file *os.File, record *walpb.Snapshot) (*raftpb.Snapshot, error) {
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	envelope := &snappb.Snapshot{}
	if err := proto.Unmarshal(data, envelope); err != nil {
		return nil, errors.WithStack(err)
	}
	if len(envelope.GetData()) == 0 || envelope.GetCrc() == 0 {
		return nil, errors.WithStack(snap.ErrEmptySnapshot)
	}
	if crc32.Checksum(envelope.GetData(), crc32cTable) != envelope.GetCrc() {
		return nil, errors.WithStack(snap.ErrCRCMismatch)
	}
	s := &raftpb.Snapshot{}
	if err := proto.Unmarshal(envelope.GetData(), s); err != nil {
		return nil, errors.WithStack(err)
	}
	if snapshotIndex(s) != record.GetIndex() || s.GetMetadata().GetTerm() != record.GetTerm() ||
		!proto.Equal(record.GetConfState(), s.GetMetadata().GetConfState()) {
		return nil, errors.New("descriptor and WAL snapshot disagree")
	}
	return s, nil
}

func verifyNormalizedToken(dir string, file *os.File, original *raftpb.Snapshot, record *walpb.Snapshot) error {
	canonical, err := readNormalizationDescriptor(file, record)
	if err != nil {
		return err
	}
	token, err := snapshotTokenForMetadata(canonical)
	if err != nil || token.CRC32C != crc32.Checksum(original.Data, crc32cTable) {
		return errors.Join(errInvalidStorageWork, err)
	}
	// The current marker may bind either the token or its inline predecessor.
	// Verify the descriptor that will survive recovery before comparing metadata.
	if err := verifyCheckpointBody(dir, canonical, record); err != nil {
		return err
	}
	canonical.Data = original.Data
	if !proto.Equal(original, canonical) {
		return errors.WithStack(errInvalidStorageWork)
	}
	return nil
}

func publishVerifiedBackup(root *os.Root, name string, source, destination os.FileInfo) error {
	backup := name + pipelineSnapshotBackupSuffix
	if err := verifyNormalizationDestination(root, backup, source); err != nil {
		return err
	}
	if destination != nil {
		if err := verifyNormalizationDestination(root, name, destination); err != nil {
			return err
		}
	}
	switch {
	case destination == nil:
		if err := renameCheckpointNoReplace(root, backup, name); err != nil {
			return err
		}
	case destination.Size() == 0:
		if err := root.Rename(backup, name); err != nil {
			return errors.WithStack(err)
		}
	default:
		return retireRecoveredBackup(root, name, source, destination)
	}
	return errors.Join(syncRaftDirectoryRoot(root), verifyNormalizationDestination(root, name, source), (checkpointDirectory{root}).verify())
}

func retireRecoveredBackup(root *os.Root, name string, source, destination os.FileInfo) error {
	// The verified token was synced through its handle. Make its name
	// durable before discarding the alternate recovery name.
	if err := syncRaftDirectoryRoot(root); err != nil {
		return err
	}
	if err := (checkpointDirectory{root}).verify(); err != nil {
		return err
	}
	if err := verifyNormalizationDestination(root, name, destination); err != nil {
		return err
	}
	backup := name + pipelineSnapshotBackupSuffix
	if err := verifyNormalizationDestination(root, backup, source); err != nil {
		return err
	}
	if err := root.Remove(backup); err != nil {
		return errors.WithStack(err)
	}
	return errors.Join(syncRaftDirectoryRoot(root), (checkpointDirectory{root}).verify())
}

func verifyNormalizationDestination(root *os.Root, name string, expected os.FileInfo) error {
	current, err := root.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !current.Mode().IsRegular() || !os.SameFile(expected, current) || current.Size() != expected.Size() || !current.ModTime().Equal(expected.ModTime()) {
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
