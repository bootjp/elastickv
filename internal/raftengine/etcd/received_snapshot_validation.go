package etcd

import (
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotTokenForMetadata(s *raftpb.Snapshot) (snapshotToken, error) {
	token, err := decodeSnapshotToken(s.GetData())
	if err != nil {
		return snapshotToken{}, err
	}
	if token.Index == 0 || token.Index != snapshotIndex(s) {
		return snapshotToken{}, errors.Wrapf(ErrFSMSnapshotTokenInvalid, "token index %d, metadata index %d", token.Index, snapshotIndex(s))
	}
	return token, nil
}

func validateSnapshotTokenIndex(s *raftpb.Snapshot) error {
	if !isSnapshotToken(s.GetData()) {
		return nil
	}
	_, err := snapshotTokenForMetadata(s)
	return err
}

// Read the CRC-verified Raft descriptor without allocating a legacy inline
// payload. Protobuf uses the last value for a singular bytes field.
type retainedSnapshotDescriptor struct {
	key    walSnapshotKey
	inline bool
	token  []byte
}

func readRetainedDescriptor(dir, name string) (d retainedSnapshotDescriptor, err error) {
	file, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return d, errors.WithStack(err)
	}
	defer func() { err = errors.CombineErrors(err, file.Close()) }()
	data, err := verifiedPipelineRaftFile(file)
	if err != nil {
		return d, err
	}
	fields, err := scanPipelineWireFile(file, data)
	if err != nil {
		return d, err
	}
	meta, err := readPipelineRaftMetadata(file, fields.bytes[2])
	if err != nil {
		return d, err
	}
	d.key = walSnapshotKey{term: meta.GetTerm(), index: meta.GetIndex()}
	body, _ := lastPipelineWireSpan(fields.bytes[1])
	d.inline = body.length > 0
	if body.length == snapshotTokenSize {
		var token [snapshotTokenSize]byte
		if _, err := file.ReadAt(token[:], body.offset); err != nil {
			return d, errors.WithStack(err)
		}
		if isSnapshotToken(token[:]) {
			d.inline = false
			d.token = token[:]
		}
	}
	return d, nil
}

func retainedSnapshotIndex(dir, name string) (uint64, error) {
	d, err := readRetainedDescriptor(dir, name)
	if err != nil {
		return 0, err
	}
	term, index := parseSnapFileTermIndex(name)
	if index == 0 || d.key != (walSnapshotKey{term: term, index: index}) {
		return 0, errors.Errorf("snapshot metadata disagrees with filename %q", name)
	}
	if d.token != nil {
		if _, err := prewriteDescriptorToken(d.token, index, name, true); err != nil {
			return 0, err
		}
	}
	return index, nil
}

// snapshotMu serializes this proof with local publication and receive claims.
// In-memory receivers have no persisted snapshot set, but can still have a
// configured directory containing retained snapshots.
func (e *Engine) receivedPathUnreferencedLocked(index uint64) (bool, error) {
	if storage := e.publishedStorage(); storage != nil {
		current, err := installedSnapshotReference(storage)
		if err != nil {
			return false, errors.WithStack(err)
		}
		if current.metadata.GetIndex() == index {
			return false, nil
		}
		if current.tokenErr != nil {
			return false, current.tokenErr
		}
	} else if e.persist != nil {
		return false, errors.WithStack(errSnapshotRequired)
	}
	return e.receivedDiskPathUnreferenced(index)
}

func (e *Engine) receivedDiskPathUnreferenced(index uint64) (bool, error) {
	if e.dataDir == "" {
		if e.persist != nil || e.baselineStartupGuard != nil {
			return false, errors.New("missing snapshot data directory")
		}
		return true, nil
	}
	dir := filepath.Join(e.dataDir, snapDirName)
	live, err := collectVerifiedSnapshotIndexes(dir)
	if e.persist == nil && e.baselineStartupGuard == nil && errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return !live[index], nil
}

func collectVerifiedSnapshotIndexes(dir string) (map[uint64]bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	live := make(map[uint64]bool, len(entries))
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == pipelineSnapshotBackupSuffix {
			return nil, errors.Errorf("snapshot normalization backup requires recovery: %q", entry.Name())
		}
		if filepath.Ext(entry.Name()) != snapFileExt {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, errors.Errorf("irregular snapshot %q", entry.Name())
		}
		retained, err := retainedSnapshotIndex(dir, entry.Name())
		if err != nil {
			return nil, err
		}
		live[retained] = true
	}
	return live, nil
}
