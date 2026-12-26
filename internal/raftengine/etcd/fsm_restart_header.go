package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

// This local cache is disposable. A mismatched record after a crash, a
// received snapshot or a downgrade costs one full CRC pass. It must never
// participate in WAL selection or authorize consumption of the KV body.
const (
	restartHeaderFile = "restart-header.v1"
	// KV headers have 8 magic bytes, a 2-byte length and at most 1024
	// payload bytes. Commit to a fixed prefix without decoding the format
	// here. Only its digest goes to disk, never any adjacent user bytes.
	restartPrefixLimit = raftengine.SnapshotHeaderReadLimit
)

type restartHeaderKey struct {
	groupID uint64
	term    uint64
	token   snapshotToken
}

func restartKey(groupID uint64, snapshot *raftpb.Snapshot) (restartHeaderKey, error) {
	token, err := snapshotTokenFor(snapshot)
	if err != nil {
		return restartHeaderKey{}, err
	}
	return restartHeaderKey{groupID: groupID, term: snapshot.GetMetadata().GetTerm(), token: token}, nil
}

func (k restartHeaderKey) digest(size uint64, prefix []byte) [sha256.Size]byte {
	buf := []byte("elastickv/fsm-restart-header/v1\x00")
	buf = binary.BigEndian.AppendUint64(buf, k.groupID)
	buf = binary.BigEndian.AppendUint64(buf, k.term)
	buf = binary.BigEndian.AppendUint64(buf, k.token.Index)
	buf = binary.BigEndian.AppendUint32(buf, k.token.CRC32C)
	buf = binary.BigEndian.AppendUint64(buf, size)
	return sha256.Sum256(append(buf, prefix...))
}

// Capture the exact bytes passed to the payload CRC writer. Reading them
// back from disk after publication could bless damage between the two.
type restartCapture struct {
	Snapshot
	prefix []byte
	size   uint64
}

func (c *restartCapture) WriteTo(w io.Writer) (int64, error) {
	n, err := c.Snapshot.WriteTo(io.MultiWriter(w, c))
	return n, errors.WithStack(err)
}

func (c *restartCapture) Write(p []byte) (int, error) {
	c.prefix = append(c.prefix, p[:min(len(p), restartPrefixLimit-len(c.prefix))]...)
	c.size += uint64(len(p))
	return len(p), nil
}

func (c *restartCapture) publish(dir string, groupID uint64, snapshot *raftpb.Snapshot) {
	key, err := restartKey(groupID, snapshot)
	if err != nil {
		slog.Warn("cannot identify local restart header", "error", err)
		return
	}
	saveRestartDigest(dir, key.digest(c.size, c.prefix))
}

func saveRestartDigest(dir string, digest [sha256.Size]byte) {
	if err := writeAndSyncFile(filepath.Join(dir, restartHeaderFile), digest[:]); err != nil {
		slog.Warn("cannot cache FSM restart header, next restart will verify the full snapshot", "error", err)
	}
}

func matchesRestartDigest(dir string, digest [sha256.Size]byte) bool {
	path := filepath.Join(dir, restartHeaderFile)
	info, err := atomicdir.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != sha256.Size {
		return false
	}
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, sha256.Size+1))
	return err == nil && bytes.Equal(data, digest[:])
}

type restartReadMode uint8

const (
	restartVerifyBody restartReadMode = iota
	restartCheckHeader
	restartRefreshHeader
)

type restartByteCounter struct {
	io.ReaderAt
	total int64
}

func (r *restartByteCounter) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	r.total += int64(n)
	if errors.Is(err, io.EOF) {
		return n, io.EOF
	}
	return n, errors.WithStack(err)
}

func (k restartHeaderKey) read(dir string, mode restartReadMode) ([]byte, error) {
	return k.readObserved(dir, mode, nil)
}

// Cold-start observers may opt into the number of logical .fsm bytes
// actually read for a skipped restore, including a cache miss's CRC pass.
func (k restartHeaderKey) readObserved(dir string, mode restartReadMode, obs raftengine.ColdStartObserver) ([]byte, error) {
	path := fsmSnapPath(dir, k.token.Index)
	file, err := os.Open(path)
	if err != nil {
		return nil, statFSMFileError(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var reader io.ReaderAt = file
	if observer, ok := obs.(interface{ SnapshotHeaderBytesRead(int64) }); ok {
		counter := &restartByteCounter{ReaderAt: file}
		defer func() { observer.SnapshotHeaderBytesRead(counter.total) }()
		reader = counter
	}
	return k.verify(reader, info.Size(), dir, mode)
}

// Check the descriptor and read only the bounded prefix when the local
// record matches. On a miss the checksum includes those very same bytes,
// so a second header read can never race validation.
func (k restartHeaderKey) verify(r io.ReaderAt, fileSize int64, dir string, mode restartReadMode) ([]byte, error) {
	path := fsmSnapPath(dir, k.token.Index)
	if _, err := verifyFSMSnapshotPrefix(r, fileSize, path, k.token.CRC32C); err != nil {
		return nil, err
	}
	size := fileSize - fsmFooterSize
	prefix := make([]byte, min(size, restartPrefixLimit))
	if _, err := r.ReadAt(prefix, 0); err != nil {
		return nil, errors.WithStack(err)
	}
	digest := k.digest(snapshotPayloadByteCount(size), prefix)
	if mode == restartVerifyBody || !matchesRestartDigest(dir, digest) {
		if err := k.verifyBody(r, size, prefix); err != nil {
			return nil, err
		}
		if mode == restartRefreshHeader {
			saveRestartDigest(dir, digest)
		}
	}
	return prefix, nil
}

func (k restartHeaderKey) verifyBody(r io.ReaderAt, size int64, prefix []byte) error {
	sum := crc32.New(crc32cTable)
	_, _ = sum.Write(prefix)
	offset := int64(len(prefix))
	body := io.NewSectionReader(r, offset, size-offset)
	n, err := io.CopyBuffer(sum, body, make([]byte, min(fsmSnapshotCRCReadBufferSize, max(1, body.Size()))))
	if err != nil {
		return errors.WithStack(err)
	}
	if n != body.Size() || sum.Sum32() != k.token.CRC32C {
		return errors.Wrapf(ErrFSMSnapshotFileCRC, "index=%d footer=%08x computed=%08x", k.token.Index, k.token.CRC32C, sum.Sum32())
	}
	return nil
}

func (k restartHeaderKey) restoreHeader(fsm StateMachine, dir string, obs raftengine.ColdStartObserver) error {
	setter, ok := fsm.(interface{ RestoreSnapshotHeader(io.Reader) error })
	if !ok {
		return applyHeaderStateOnSkip(fsm, fsmSnapPath(dir, k.token.Index), k.token.CRC32C)
	}
	prefix, err := k.readObserved(dir, restartRefreshHeader, obs)
	if err != nil {
		return err
	}
	return errors.Wrap(setter.RestoreSnapshotHeader(bytes.NewReader(prefix)), "restore verified snapshot header")
}
