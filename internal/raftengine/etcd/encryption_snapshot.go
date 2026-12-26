package etcd

import (
	"bytes"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
)

// EncryptionSnapshotHeader supplies just the verified startup prefix to
// the sidecar checkpoint guard. Keep the selected descriptor open across
// any concurrent snapshot publication or purge.
func (e *Engine) EncryptionSnapshotHeader() (io.ReadCloser, uint64, error) {
	return e.encryptionSnapshot(true)
}

// EncryptionSnapshot returns only the snapshot currently installed in this
// engine, never an unreferenced/newer file found by directory enumeration.
// The caller may use its metadata only after the token and full payload agree.
func (e *Engine) EncryptionSnapshot() (io.ReadCloser, uint64, error) {
	return e.encryptionSnapshot(false)
}

func (e *Engine) encryptionSnapshot(headerOnly bool) (io.ReadCloser, uint64, error) {
	if e == nil || e.storage == nil {
		return nil, 0, errors.New("encryption snapshot: engine storage unavailable")
	}
	source, err := e.openEncryptionSnapshotSource()
	if err != nil {
		return nil, 0, err
	}
	if source.file == nil {
		if source.index == 0 {
			return nil, 0, nil
		}
		return io.NopCloser(bytes.NewReader(source.legacy)), source.index, nil
	}
	if headerOnly {
		return source.readHeader()
	}
	file := source.file
	if err := verifySnapshotDescriptor(file, file.Name(), source.key.token.CRC32C); err != nil {
		_ = file.Close()
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, 0, errors.WithStack(err)
	}
	return &limitedReadCloser{Reader: io.LimitReader(file, info.Size()-fsmFooterSize), Closer: file}, source.index, nil
}

type encryptionSnapshotSource struct {
	file   *os.File
	legacy []byte
	index  uint64
	key    restartHeaderKey
}

func (s encryptionSnapshotSource) readHeader() (io.ReadCloser, uint64, error) {
	defer s.file.Close()
	info, err := s.file.Stat()
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	prefix, err := s.key.verify(s.file, info.Size(), filepath.Dir(s.file.Name()), restartCheckHeader)
	if err != nil {
		return nil, 0, err
	}
	return io.NopCloser(bytes.NewReader(prefix)), s.index, nil
}

func (e *Engine) openEncryptionSnapshotSource() (encryptionSnapshotSource, error) {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	var source encryptionSnapshotSource
	snapshot, err := e.storage.Snapshot()
	if err != nil {
		return source, errors.Wrap(err, "encryption snapshot: read installed snapshot")
	}
	if etcdraft.IsEmptySnap(snapshot) || len(snapshot.Data) == 0 {
		return source, nil
	}
	source.index = snapshot.GetMetadata().GetIndex()
	if !isSnapshotToken(snapshot.Data) {
		source.legacy = snapshot.Data
		return source, nil
	}
	source.key, err = restartKey(e.groupID, snapshot)
	if err != nil {
		return source, err
	}
	source.file, err = os.Open(fsmSnapPath(e.fsmSnapDir, source.index))
	if err != nil {
		return source, statFSMFileError(err)
	}
	return source, nil
}
