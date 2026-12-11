package etcd

import (
	"encoding/binary"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
)

// defaultMaxSnapshotPayloadBytes is the receive-side cap on a single snapshot
// stream's spooled payload. Production hit a 1 GiB ceiling here that was
// silently rejecting real-world FSM transfers (1.35 GiB+), so the receiver
// returned errSnapshotPayloadTooLarge mid-stream, the gRPC stream broke,
// and etcd raft retried — indefinitely, since each retry hit the same wall.
// Followers stuck at stale applied indices, leader sustained ~100 MB/s
// outbound, host disks saturated for hours.
//
// 16 GiB is sized as ~12× the production-observed FSM size so the limit
// does not drift back into the runway as data grows. The cap still exists
// so a misbehaving / compromised peer cannot stream unbounded data into
// the spool dir; operators can raise it further via
// ELASTICKV_RAFT_MAX_SNAPSHOT_PAYLOAD_BYTES if a real FSM ever exceeds
// even this default.
const defaultMaxSnapshotPayloadBytes int64 = 16 << 30 // 16 GiB

const maxSnapshotPayloadBytesEnvVar = "ELASTICKV_RAFT_MAX_SNAPSHOT_PAYLOAD_BYTES"

const snapshotSpoolMinFreeBytesEnvVar = "ELASTICKV_RAFT_SNAPSHOT_SPOOL_MIN_FREE_BYTES"

const defaultReceiveSnapshotSpoolMinFreeBytes int64 = 1 << 30 // 1 GiB

// resolveMaxSnapshotPayloadBytes evaluates the env override once per spool
// creation. Snapshots are infrequent enough that one Getenv + ParseInt per
// spool is invisible in profiles, and resolving at construction means tests
// that flip the env via t.Setenv don't have to mutate process-wide globals.
func resolveMaxSnapshotPayloadBytes() int64 {
	v := strings.TrimSpace(os.Getenv(maxSnapshotPayloadBytesEnvVar))
	if v == "" {
		return defaultMaxSnapshotPayloadBytes
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		slog.Warn("invalid ELASTICKV_RAFT_MAX_SNAPSHOT_PAYLOAD_BYTES; using default",
			"value", v, "default_bytes", defaultMaxSnapshotPayloadBytes)
		return defaultMaxSnapshotPayloadBytes
	}
	return n
}

func resolveSnapshotSpoolMinFreeBytes(defaultBytes int64) int64 {
	v := strings.TrimSpace(os.Getenv(snapshotSpoolMinFreeBytesEnvVar))
	if v == "" {
		return defaultBytes
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		slog.Warn("invalid ELASTICKV_RAFT_SNAPSHOT_SPOOL_MIN_FREE_BYTES; using default",
			"value", v, "default_bytes", defaultBytes)
		return defaultBytes
	}
	return n
}

var errSnapshotPayloadTooLarge = errors.New("etcd raft snapshot payload exceeds limit")

var errSnapshotSpoolDiskHeadroom = errors.New("etcd raft snapshot spool insufficient disk headroom")

// snapshotSyncDir indirects fsync-on-directory through a package var so a
// fault-injection test can simulate "publication succeeded but the fsync that
// would persist the directory entry failed" — that's the partial-failure
// path FinalizeAsFSMFile's stepwise state-clearing was added to handle,
// and without an injection seam there's no portable way to reproduce it.
var snapshotSyncDir = syncDir

var snapshotSpoolAvailableBytes = snapshotSpoolAvailableBytesFS

const snapshotSpoolPrefix = "elastickv-etcd-snapshot-"
const snapshotSpoolPattern = snapshotSpoolPrefix + "*"

type snapshotSpool struct {
	pin          *plaintextSnapshotPin
	lease        *receivedSnapshotLease
	file         *os.File
	path         string
	size         int64
	maxSize      int64
	minFreeBytes int64
}

func newSnapshotSpool(dir string) (*snapshotSpool, error) {
	return newSnapshotSpoolWithLimits(dir, resolveMaxSnapshotPayloadBytes(), 0)
}

func newReceiveSnapshotSpool(dir string) (*snapshotSpool, error) {
	maxSize := resolveMaxSnapshotPayloadBytes()
	// Keep a fixed emergency reserve after receive-side spooling. Tying this
	// reserve to the configured maximum snapshot size made the default 16 GiB
	// cap also require 16 GiB of free space after every chunk; production nodes
	// with enough space for a real 13 GiB FSM snapshot were rejecting the stream
	// around 4 GiB and retrying forever. Operators that restore into a layout
	// needing a larger reserve can still raise it with the env knob.
	return newSnapshotSpoolWithLimits(dir, maxSize, resolveSnapshotSpoolMinFreeBytes(defaultReceiveSnapshotSpoolMinFreeBytes))
}

func newSnapshotSpoolWithLimits(dir string, maxSize, minFreeBytes int64) (*snapshotSpool, error) {
	file, err := os.CreateTemp(dir, snapshotSpoolPattern)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &snapshotSpool{
		file:         file,
		path:         file.Name(),
		maxSize:      maxSize,
		minFreeBytes: minFreeBytes,
	}, nil
}

func (s *snapshotSpool) Write(p []byte) (int, error) {
	// Subtraction-based comparison so the cap check stays correct even when
	// s.maxSize is set to a value near math.MaxInt64 via the env override:
	// `int64(len(p))+s.size > s.maxSize` would overflow into a negative number
	// at large maxSize and let the write through. `int64(len(p)) > s.maxSize-s.size`
	// stays in [0, maxSize] and rejects the same payloads correctly.
	if int64(len(p)) > s.maxSize-s.size {
		return 0, errors.Wrapf(errSnapshotPayloadTooLarge, "adding %d bytes to current %d would exceed limit %d", len(p), s.size, s.maxSize)
	}
	if err := s.checkDiskHeadroom(len(p)); err != nil {
		return 0, err
	}
	n, err := s.file.Write(p)
	s.size += int64(n)
	if err != nil {
		return n, errors.WithStack(err)
	}
	return n, nil
}

func (s *snapshotSpool) checkDiskHeadroom(writeBytes int) error {
	if writeBytes <= 0 || s.minFreeBytes <= 0 {
		return nil
	}
	available, err := snapshotSpoolAvailableBytes(filepath.Dir(s.path))
	if err != nil {
		return errors.WithStack(err)
	}
	if available < 0 {
		available = 0
	}
	if s.minFreeBytes > math.MaxInt64-int64(writeBytes) {
		return errors.Wrapf(errSnapshotSpoolDiskHeadroom,
			"write_bytes=%d min_free_bytes=%d available_bytes=%d",
			writeBytes, s.minFreeBytes, available)
	}
	required := s.minFreeBytes + int64(writeBytes)
	if available < required {
		return errors.Wrapf(errSnapshotSpoolDiskHeadroom,
			"write_bytes=%d min_free_bytes=%d available_bytes=%d",
			writeBytes, s.minFreeBytes, available)
	}
	return nil
}

func (s *snapshotSpool) Bytes() ([]byte, error) {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, errors.WithStack(err)
	}
	// Pre-allocate from the bytes we have already accepted past Write's
	// per-call cap check, instead of letting io.ReadAll grow the buffer
	// through several power-of-two doublings (a 1.35 GiB receive would
	// trigger ~30 reallocs and copy the running total each time). s.size
	// is the truth-of-record for what's on disk because Write only
	// increments it on successful os.File.Write returns.
	buf := make([]byte, s.size)
	if _, err := io.ReadFull(s.file, buf); err != nil {
		return nil, errors.WithStack(err)
	}
	return buf, nil
}

func (s *snapshotSpool) Reader() (io.Reader, error) {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, errors.WithStack(err)
	}
	return s.file, nil
}

// FinalizeAsFSMFile rewrites the spool file as a fully-formed .fsm snapshot
// (payload + 4-byte big-endian CRC32C footer) and publishes it without
// replacing an existing fsmSnapPath(fsmSnapDir, index). On success, ownership
// transfers to fsmSnapDir and subsequent Close() becomes a no-op.
//
// The caller is responsible for having computed crc32c over the bytes
// already written to the spool (see crc32CWriter). This is the streaming
// receive-side counterpart of writeFSMSnapshotFile / writeFSMSnapshotPayload
// (sender-side in fsm_snapshot_file.go), and the on-disk format is identical
// so openAndRestoreFSMSnapshot can read either source uniformly.
//
// Memory safety: this is the path that lets receiveSnapshotStream avoid
// materializing a multi-GiB Snapshot.Data []byte. The spool file already
// holds the payload; we only append 4 bytes and link it. Heap stays flat
// regardless of FSM size.
//
// Filesystem requirement: the spool file MUST be on the same filesystem as
// fsmSnapDir, otherwise os.Link returns syscall.EXDEV and the receive
// fails (the leader will retry indefinitely with no chance of success).
// receiveSnapshotStream guarantees this by creating the spool inside
// fsmSnapDir when the streaming-token path is wired; standard engine
// wiring (engine.go) keeps both spoolDir and fsmSnapDir under cfg.DataDir,
// so the constraint is satisfied even on the legacy fallback path.
func (s *snapshotSpool) FinalizeAsFSMFile(fsmSnapDir string, index uint64, crc32c uint32) error {
	if s == nil || s.file == nil {
		return errors.New("snapshot spool: finalize on closed/nil spool")
	}
	if s.lease != nil && s.lease.index != index {
		return errors.WithStack(errSnapshotMetadataNil)
	}

	// State is cleared at each successful step so a deferred caller-side
	// spool.Close() never tries to operate on a resource we already
	// released. Two failure modes the original single-defer version would
	// have produced misleading errors for, that this stepwise approach
	// avoids:
	//   1. file.Close() succeeds, os.Link() fails → s.file=nil but s.path
	//      still valid, so Close() correctly removes the half-written
	//      spool file at its original path (the link never happened).
	//   2. os.Link() succeeds, syncDir() fails → s.file=nil AND s.path=""
	//      so Close() is a no-op. Without the per-step clear, Close()
	//      would attempt os.Remove(s.path) and surface a misleading
	//      ErrNotExist that buries the real syncDir error.
	if err := s.checkDiskHeadroom(fsmFooterSize); err != nil {
		return err
	}
	if err := binary.Write(s.file, binary.BigEndian, crc32c); err != nil {
		return errors.WithStack(err)
	}
	if err := s.file.Sync(); err != nil {
		return errors.WithStack(err)
	}
	closeErr := s.file.Close()
	// File descriptor is released by os.File.Close before it returns, even
	// on error (the underlying fd is invalidated atomically before the
	// close syscall). Clearing s.file unconditionally avoids a double-Close
	// from the deferred caller-side Close that would log a confusing
	// os.ErrClosed warning on top of the real error.
	s.file = nil
	if closeErr != nil {
		return errors.WithStack(closeErr)
	}
	return s.publishFSMFile(fsmSnapDir, index)
}

func (s *snapshotSpool) publishFSMFile(fsmSnapDir string, index uint64) error {
	finalPath := fsmSnapPath(fsmSnapDir, index)
	if mkErr := os.MkdirAll(fsmSnapDir, defaultDirPerm); mkErr != nil {
		return errors.WithStack(mkErr)
	}
	if err := s.publishLink(finalPath, index, os.Remove); err != nil {
		return err
	}
	s.path = "" // file no longer at this path; subsequent Close() must not try to remove it.

	if syErr := snapshotSyncDir(fsmSnapDir); syErr != nil {
		return errors.WithStack(syErr)
	}
	return nil
}

func (s *snapshotSpool) publishLink(finalPath string, index uint64, removeSpool func(string) error) error {
	pin := s.pin
	if s.lease == nil && (pin == nil || pin.file == nil) {
		file, err := os.Open(s.path)
		if err != nil {
			return errors.WithStack(err)
		}
		defer file.Close()
		pin = &plaintextSnapshotPin{file: file}
	}
	if err := os.Link(s.path, finalPath); err != nil {
		return errors.WithStack(err)
	}
	if s.lease != nil {
		s.lease.published = true
		return errors.WithStack(removeSpool(s.path))
	}
	if err := removeSpool(s.path); err != nil {
		return errors.WithStack(errors.CombineErrors(err, pin.removeIfUnreferenced(finalPath, index)))
	}
	return nil
}

// cleanupStaleSnapshotSpools removes orphaned snapshot spool files left behind
// by a previous engine instance that crashed before Close could run.
func cleanupStaleSnapshotSpools(dir string) error {
	return cleanupOwnedTempFiles(dir, snapshotSpoolPrefix)
}

func (s *snapshotSpool) Close() error {
	if s == nil {
		return nil
	}
	var err error
	if s.file != nil {
		err = errors.CombineErrors(err, errors.WithStack(s.file.Close()))
	}
	// Skip removal once FinalizeAsFSMFile has handed ownership of the file
	// off to fsmSnapDir (it nils path after unlinking the spool name).
	if s.path != "" {
		err = errors.CombineErrors(err, errors.WithStack(os.Remove(s.path)))
	}
	return errors.WithStack(err)
}
