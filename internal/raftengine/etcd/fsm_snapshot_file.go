package etcd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

const (
	fsmSnapDirName       = "fsm-snap"
	snapFileExt          = ".snap"
	fsmFileExt           = ".fsm"
	fsmTmpFileSuffix     = ".fsm.tmp"
	snapshotTokenSize    = 17 // 4 (magic) + 1 (version) + 8 (index) + 4 (crc32c)
	snapshotTokenVersion = byte(0x01)
	prewriteSnapKeep     = 1

	// fsmFooterSize is the size of the CRC32C footer appended to each .fsm file.
	fsmFooterSize = 4

	// fsmMinFileSize is the minimum valid .fsm size: 0 bytes payload + 4 bytes CRC footer.
	// A state machine with empty state writes only the 4-byte CRC footer, which is valid.
	fsmMinFileSize = fsmFooterSize

	// snapshotTokenMagicLen is the number of magic bytes at the start of a token.
	snapshotTokenMagicLen = 4

	// fsmRestoreReadAhead is the bufio read-ahead size used when restoring .fsm files.
	fsmRestoreReadAhead = 1 << 20 // 1 MiB
	// fsmSnapshotCRCReadBufferSize bounds the buffer for checksum-only reads.
	fsmSnapshotCRCReadBufferSize = 12 << 20 // 12 MiB

	// fsmWriteBufSize is the bufio.Writer buffer size used when writing .fsm files.
	fsmWriteBufSize = 1 << 20 // 1 MiB

	// defaultMaxRetainedFSMSnapshotBytes bounds retained .fsm payload bytes
	// after successful snapshot publication. Large production FSM snapshots can
	// be tens of GiB; keeping defaultMaxSnapFiles full copies leaves too little
	// headroom for the next receive-side spool.
	defaultMaxRetainedFSMSnapshotBytes = int64(16 << 30) // 16 GiB

	// fsmMaxInMemPayload is the maximum payload size that readFSMSnapshotPayload
	// will materialise into memory. Larger snapshots must use the streaming path
	// (openFSMSnapshotPayloadReader) to avoid OOM. 1 GiB is chosen as a generous
	// upper bound; real FSM payloads for this workload are typically much smaller.
	fsmMaxInMemPayload = int64(1 << 30) // 1 GiB
)

const maxRetainedFSMSnapshotBytesEnvVar = "ELASTICKV_RAFT_MAX_RETAINED_FSM_SNAPSHOT_BYTES"

var (
	snapshotTokenMagic = [snapshotTokenMagicLen]byte{'E', 'K', 'V', 'T'}
	crc32cTable        = crc32.MakeTable(crc32.Castagnoli)
)

var (
	// ErrFSMSnapshotFileCRC is returned when the on-disk CRC32C footer does not
	// match the computed checksum — the .fsm file is corrupt.
	ErrFSMSnapshotFileCRC = errors.New("fsm snapshot: file CRC32C mismatch (file corrupt)")

	// ErrFSMSnapshotTokenCRC is returned when the footer and the token CRC
	// disagree before restore — the metadata is suspect; do not auto-rewrite.
	ErrFSMSnapshotTokenCRC = errors.New("fsm snapshot: token CRC32C mismatch (metadata corrupt)")

	// ErrFSMSnapshotNotFound is returned when the expected .fsm file is absent.
	ErrFSMSnapshotNotFound = errors.New("fsm snapshot: file not found")

	// ErrFSMSnapshotTooSmall is returned when the file is shorter than the
	// minimum valid .fsm size (0 or more bytes payload + 4 bytes CRC footer).
	ErrFSMSnapshotTooSmall = errors.New("fsm snapshot: file too small to contain footer")

	// ErrFSMSnapshotTokenInvalid is returned when the token bytes cannot be
	// decoded (wrong length or magic prefix).
	ErrFSMSnapshotTokenInvalid = errors.New("fsm snapshot: token format invalid")

	// ErrFSMSnapshotTooLarge is returned when the payload exceeds fsmMaxInMemPayload.
	// Callers should switch to the streaming path (openFSMSnapshotPayloadReader).
	ErrFSMSnapshotTooLarge = errors.New("fsm snapshot: payload exceeds maximum in-memory size limit")
)

// snapshotToken holds the decoded fields of a 17-byte raftpb.Snapshot.Data token.
type snapshotToken struct {
	Index  uint64
	CRC32C uint32
}

// isSnapshotToken returns true if data is exactly snapshotTokenSize bytes and
// begins with the EKVT magic prefix. The length check prevents false positives
// from legacy FSM payloads that happen to start with the same magic bytes:
// a false positive in dispatchSnapshot would cause decodeSnapshotToken to fail
// and block the send instead of falling back to the legacy path.
func isSnapshotToken(data []byte) bool {
	if len(data) != snapshotTokenSize {
		return false
	}
	return [snapshotTokenMagicLen]byte(data[:snapshotTokenMagicLen]) == snapshotTokenMagic
}

// encodeSnapshotToken encodes index and crc32c into the 17-byte token format:
//
//	[magic:4][version:1][index:8][crc32c:4]
func encodeSnapshotToken(index uint64, crc32c uint32) []byte {
	token := make([]byte, snapshotTokenSize)
	copy(token[:snapshotTokenMagicLen], snapshotTokenMagic[:])
	token[snapshotTokenMagicLen] = snapshotTokenVersion
	binary.BigEndian.PutUint64(token[5:13], index)
	binary.BigEndian.PutUint32(token[13:17], crc32c)
	return token
}

func snapshotTokenFor(snapshot *raftpb.Snapshot) (snapshotToken, error) {
	token, err := decodeSnapshotToken(snapshot.GetData())
	if err != nil {
		return snapshotToken{}, err
	}
	if token.Index != snapshotIndex(snapshot) {
		return snapshotToken{}, errors.WithStack(ErrFSMSnapshotTokenInvalid)
	}
	return token, nil
}

// decodeSnapshotToken parses the 17-byte token. Returns ErrFSMSnapshotTokenInvalid
// if the length or magic is wrong.
func decodeSnapshotToken(data []byte) (snapshotToken, error) {
	if len(data) != snapshotTokenSize {
		return snapshotToken{}, errors.Wrapf(ErrFSMSnapshotTokenInvalid,
			"expected %d bytes, got %d", snapshotTokenSize, len(data))
	}
	if [snapshotTokenMagicLen]byte(data[:snapshotTokenMagicLen]) != snapshotTokenMagic {
		return snapshotToken{}, errors.Wrapf(ErrFSMSnapshotTokenInvalid,
			"invalid magic: %x", data[:snapshotTokenMagicLen])
	}
	if data[snapshotTokenMagicLen] != snapshotTokenVersion {
		return snapshotToken{}, errors.Wrapf(ErrFSMSnapshotTokenInvalid,
			"unknown version: %d", data[snapshotTokenMagicLen])
	}
	return snapshotToken{
		Index:  binary.BigEndian.Uint64(data[5:13]),
		CRC32C: binary.BigEndian.Uint32(data[13:17]),
	}, nil
}

// fsmSnapPath returns the canonical zero-padded hex path for a .fsm snapshot file.
func fsmSnapPath(fsmSnapDir string, index uint64) string {
	return filepath.Join(fsmSnapDir, fmt.Sprintf("%016x%s", index, fsmFileExt))
}

// parseSnapFileIndex extracts the applied index from an etcd snapshotter filename.
// Snap files are named "{term:016x}-{index:016x}.snap".
// Returns 0 on parse failure.
func parseSnapFileIndex(name string) uint64 {
	_, index := parseSnapFileTermIndex(name)
	return index
}

func parseSnapFileTermIndex(name string) (uint64, uint64) {
	base := strings.TrimSuffix(name, snapFileExt)
	idx := strings.LastIndex(base, "-")
	if idx < 0 {
		return 0, 0
	}
	term, err := strconv.ParseUint(base[:idx], 16, 64)
	if err != nil {
		return 0, 0
	}
	index, err := strconv.ParseUint(base[idx+1:], 16, 64)
	if err != nil {
		return 0, 0
	}
	return term, index
}

// crc32CWriter wraps an io.Writer and accumulates a CRC32C checksum over all
// bytes written through it.
type crc32CWriter struct {
	w io.Writer
	h hash.Hash32
}

func newCRC32CWriter(w io.Writer) *crc32CWriter {
	return &crc32CWriter{w: w, h: crc32.New(crc32cTable)}
}

func (c *crc32CWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.h.Write(p[:n])
	if err != nil {
		return n, errors.WithStack(err)
	}
	return n, nil
}

func (c *crc32CWriter) Sum32() uint32 { return c.h.Sum32() }

// writeFSMSnapshotFile writes the FSM snapshot to disk with a CRC32C footer.
//
// Write sequence (crash-safe):
//  1. os.CreateTemp → *.fsm.tmp
//  2. snapshot.WriteTo → stream FSM payload + accumulate CRC
//  3. binary.Write   → append 4-byte CRC footer
//  4. Sync           → flush to durable storage
//  5. Close          → release fd before rename
//  6. os.Rename      → atomic commit (tmp → final)
//  7. syncDir        → persist directory entry
//
// Returns the CRC32C of the payload (excluding the footer) so the caller can
// embed it in the raftpb.Snapshot.Data token.
func writeFSMSnapshotFile(snapshot Snapshot, fsmSnapDir string, index uint64) (uint32, error) {
	// The Raft owner prepares the group data directory before snapshotting.
	if err := ensureFSMSnapshotDir(fsmSnapDir); err != nil {
		return 0, errors.WithStack(err)
	}

	tmpFile, err := os.CreateTemp(fsmSnapDir, "*.fsm.tmp")
	if err != nil {
		return 0, errors.WithStack(err)
	}
	tmpPath := tmpFile.Name()
	finalPath := fsmSnapPath(fsmSnapDir, index)

	// closed tracks whether the caller has closed tmpFile so the defer
	// does not attempt a second close (double-close on failure paths).
	closed := false
	defer func() {
		if !closed {
			_ = tmpFile.Close()
			_ = atomicdir.Remove(tmpPath)
		}
	}()

	checksum, err := writeFSMSnapshotPayload(snapshot, tmpFile)
	if err != nil {
		return 0, err
	}

	// Close before rename: required on Windows, and best practice on Unix to
	// ensure all buffered data is visible to the rename target.
	closed = true
	if err := tmpFile.Close(); err != nil {
		_ = atomicdir.Remove(tmpPath)
		return 0, errors.WithStack(err)
	}

	if err := atomicdir.RenameSibling(tmpPath, finalPath); err != nil {
		_ = atomicdir.Remove(tmpPath)
		return 0, errors.WithStack(err)
	}
	if err := syncDir(fsmSnapDir); err != nil {
		return 0, errors.WithStack(err)
	}

	return checksum, nil
}

func ensureFSMSnapshotDir(dir string) error {
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return errors.WithStack(err)
	}
	defer parent.Close()
	return errors.WithStack(parent.MkdirAll(filepath.Base(dir), defaultDirPerm))
}

// writeFSMSnapshotPayload streams the snapshot into f, appends the CRC32C
// footer, flushes the bufio buffer, and syncs the file. The caller is
// responsible for closing f; this function intentionally does not call
// f.Close() so that ownership of the file descriptor remains unambiguous.
func writeFSMSnapshotPayload(snapshot Snapshot, f *os.File) (uint32, error) {
	bw := bufio.NewWriterSize(f, fsmWriteBufSize)
	crcWriter := newCRC32CWriter(bw)
	if _, err := snapshot.WriteTo(crcWriter); err != nil {
		return 0, errors.WithStack(err)
	}

	checksum := crcWriter.Sum32()
	if err := binary.Write(bw, binary.BigEndian, checksum); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := bw.Flush(); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := f.Sync(); err != nil {
		return 0, errors.WithStack(err)
	}
	return checksum, nil
}

// openAndRestoreFSMSnapshot opens the .fsm file at path, verifies the CRC, and
// restores the FSM state in a single streaming pass.
//
// Token fail-fast: the on-disk footer is compared to tokenCRC BEFORE fsm.Restore
// is called to avoid mutating the FSM with corrupt data.
//
// Returns typed errors (ErrFSMSnapshotFileCRC, ErrFSMSnapshotTokenCRC, etc.) to
// allow the caller to take the correct recovery action.
func openAndRestoreFSMSnapshot(fsm StateMachine, path string, tokenCRC uint32, index uint64) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return statFSMFileError(err)
	}
	if err := verifySnapshotDescriptor(f, path, tokenCRC); err != nil {
		return errors.Join(err, f.Close())
	}
	r, err := openFSMPayloadFromFD(f)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	return restoreIndexedSnapshot(fsm, bufio.NewReaderSize(r, fsmRestoreReadAhead), index)
}

// readFSMFooter checks the stored CRC without moving the payload cursor.
func readFSMFooter(f io.ReaderAt, fileSize int64) (uint32, error) {
	var footer [fsmFooterSize]byte
	if _, err := f.ReadAt(footer[:], fileSize-fsmFooterSize); err != nil {
		return 0, errors.WithStack(err)
	}
	return binary.BigEndian.Uint32(footer[:]), nil
}

func verifySnapshotDescriptor(file *os.File, path string, tokenCRC uint32) error {
	info, err := file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	footer, err := verifyFSMSnapshotPrefix(file, info.Size(), path, tokenCRC)
	if err != nil {
		return err
	}
	computed, err := computeFSMSnapshotPayloadCRC(file, info.Size())
	if err != nil {
		return err
	}
	if computed != footer {
		return errors.Wrapf(ErrFSMSnapshotFileCRC, "path=%s footer=%08x computed=%08x", path, footer, computed)
	}
	_, err = file.Seek(0, io.SeekStart)
	return errors.WithStack(err)
}

func computeFSMSnapshotPayloadCRC(f *os.File, fileSize int64) (uint32, error) {
	return computeFSMSnapshotPayloadCRCContext(context.Background(), f, fileSize)
}

func computeFSMSnapshotPayloadCRCContext(ctx context.Context, f *os.File, fileSize int64) (uint32, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, errors.WithStack(err)
	}
	payload := &io.LimitedReader{R: migrationContextReader{ctx: ctx, r: f}, N: fileSize - fsmFooterSize}
	h := crc32.New(crc32cTable)
	bufSize := min(fsmSnapshotCRCReadBufferSize, max(1, payload.N))
	if _, err := io.CopyBuffer(h, payload, make([]byte, bufSize)); err != nil {
		return 0, errors.WithStack(err)
	}
	if payload.N != 0 {
		return 0, errors.WithStack(io.EOF)
	}
	return h.Sum32(), nil
}

// verifyFSMSnapshotFile performs a read-only CRC check without restoring the FSM.
// Used for startup orphan detection. Pass tokenCRC=0 to skip the token comparison.
func verifyFSMSnapshotFile(path string, tokenCRC uint32) error {
	return verifyFSMSnapshotFileWithToken(path, tokenCRC, tokenCRC != 0)
}

func verifyFSMSnapshotFileWithToken(path string, tokenCRC uint32, checkToken bool) error {
	return verifyFSMSnapshotFileWithContext(context.Background(), path, tokenCRC, checkToken)
}

func verifyFSMSnapshotFileWithContext(ctx context.Context, path string, tokenCRC uint32, checkToken bool) error {
	// Open before stat to eliminate the TOCTOU window between path lookup
	// and file open (consistent with openAndRestoreFSMSnapshot).
	f, err := os.Open(path)
	if err != nil {
		return statFSMFileError(err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if info.Size() < fsmMinFileSize {
		return errors.Wrapf(ErrFSMSnapshotTooSmall,
			"file too small: %d bytes (minimum %d)", info.Size(), fsmMinFileSize)
	}

	computed, err := computeFSMSnapshotPayloadCRCContext(ctx, f, info.Size())
	if err != nil {
		return err
	}

	var footer uint32
	if err := binary.Read(f, binary.BigEndian, &footer); err != nil {
		return errors.WithStack(err)
	}
	if computed != footer {
		return errors.Wrapf(ErrFSMSnapshotFileCRC,
			"path=%s footer=%08x computed=%08x", path, footer, computed)
	}
	if checkToken && computed != tokenCRC {
		return errors.Wrapf(ErrFSMSnapshotTokenCRC,
			"path=%s footer=%08x token=%08x", path, footer, tokenCRC)
	}
	return nil
}

func newestFSMSnapshot(dataDir string) (raftpb.Snapshot, error) {
	walDir := filepath.Join(dataDir, walDirName)
	if !wal.Exist(walDir) {
		return raftpb.Snapshot{}, nil
	}
	logger := zap.NewNop()
	markers, err := wal.ValidSnapshotEntries(logger, walDir)
	if err != nil {
		return raftpb.Snapshot{}, errors.WithStack(err)
	}
	// Match Snapshotter.LoadNewestAvailable's reverse name order and
	// fallback, without removing db.tmp files or renaming broken snapshots.
	dir := filepath.Join(dataDir, snapDirName)
	paths, err := preflightSnapshotPaths(dir)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	for i := len(paths) - 1; i >= 0; i-- {
		candidate, err := etcdsnap.Read(logger, paths[i])
		if err != nil {
			continue
		}
		marker, err := matchingSnapshotMarker(candidate, markers)
		if err != nil {
			return raftpb.Snapshot{}, err
		}
		if marker != nil {
			return *candidate, nil
		}
	}
	return raftpb.Snapshot{}, nil
}

// Model prepareDataDirs without changing the directory. A normalization
// backup replaces its original at startup, even when both files exist.
// Use the original name for ordering, and the saved file for reading.
func preflightSnapshotPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	paths := make(map[string]string)
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case strings.HasPrefix(name, snapshotStagePrefix):
			continue
		case strings.HasSuffix(name, pipelineSnapshotBackupSuffix):
			original, err := pipelineBackupOriginal(dir, entry)
			if err != nil {
				return nil, err
			}
			// os.ReadDir returns sorted names. An original, if present,
			// necessarily precedes the same name with a suffix.
			paths[original] = filepath.Join(dir, name)
		case strings.HasSuffix(name, snapFileExt) && !strings.HasPrefix(name, "db.tmp"):
			paths[name] = filepath.Join(dir, name)
		}
	}
	names := make([]string, 0, len(paths))
	for name := range paths {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		names[i] = paths[name]
	}
	return names, nil
}

// ReadNewestFSMSnapshotHeader is the read-only preflight path for the
// encryption cutover guard. Supply the offline Pebble applied index or
// zero when uncertain. Validate the body before allocating an epoch if a
// restore may consume it. Only the bounded prefix is safe to parse.
func ReadNewestFSMSnapshotHeader(dataDir string, groupID, applied uint64) ([]byte, bool, error) {
	snapshot, err := newestFSMSnapshot(dataDir)
	if err != nil || len(snapshot.Data) == 0 {
		return nil, false, err
	}
	if !isSnapshotToken(snapshot.Data) {
		return snapshot.Data[:min(restartPrefixLimit, len(snapshot.Data))], true, nil
	}
	key, err := restartKey(groupID, &snapshot)
	if err != nil {
		return nil, false, err
	}
	mode := restartVerifyBody
	if canReusePreflightFSM(dataDir, &snapshot, applied) {
		mode = restartCheckHeader
	}
	prefix, err := key.read(filepath.Join(dataDir, fsmSnapDirName), mode)
	return prefix, err == nil, err
}

// The engine makes its own decision after opening both stores. This
// conservative probe only selects how much the earlier guard must verify.
func canReusePreflightFSM(dir string, snapshot *raftpb.Snapshot, applied uint64) bool {
	index := snapshotIndex(snapshot)
	if applied == 0 || applied < index {
		return false
	}
	// External restore and authenticated snapshot generation recovery
	// have independent verification paths, even with current Pebble.
	for _, path := range []string{externalRestoreOriginFile, filepath.Join("fsm.db", atomicdir.SnapshotGenerationFile)} {
		if _, err := atomicdir.Lstat(filepath.Join(dir, path)); !errors.Is(err, os.ErrNotExist) {
			return false
		}
	}
	if applied == index {
		// ValidSnapshotEntries already checked this marker is committed.
		return true
	}
	state, err := wal.Verify(zap.NewNop(), filepath.Join(dir, walDirName), raftSnapshotMarker(snapshot))
	return err == nil && applied <= state.GetCommit()
}

// OpenNewestFSMSnapshotPayload verifies the complete payload referenced by
// the newest persisted Raft snapshot. It never repairs the WAL or FSM.
func OpenNewestFSMSnapshotPayload(dataDir string) (io.ReadCloser, bool, error) {
	snapshot, err := newestFSMSnapshot(dataDir)
	if err != nil {
		return nil, false, err
	}
	if len(snapshot.Data) == 0 {
		return nil, false, nil
	}
	if !isSnapshotToken(snapshot.Data) {
		return io.NopCloser(bytes.NewReader(snapshot.Data)), true, nil
	}
	tok, err := snapshotTokenFor(&snapshot)
	if err != nil {
		return nil, false, err
	}
	path := fsmSnapPath(filepath.Join(dataDir, fsmSnapDirName), tok.Index)
	if err := verifyFSMSnapshotFileWithToken(path, tok.CRC32C, true); err != nil {
		return nil, false, err
	}
	r, err := openFSMSnapshotPayloadReader(path)
	if err != nil {
		return nil, false, err
	}
	return r, true, nil
}

// limitedReadCloser pairs an io.Reader (typically a LimitReader over a file)
// with the underlying io.Closer so the file descriptor is released after streaming.
type limitedReadCloser struct {
	io.Reader
	io.Closer
}

// openFSMSnapshotPayloadReader opens the .fsm file at path and returns a
// ReadCloser over exactly the payload bytes (file size minus the 4-byte CRC
// footer). The caller must call Close() to release the file descriptor.
//
// This is the streaming counterpart to readFSMSnapshotPayload: no large buffer
// is allocated, so it is suitable for bridge-mode forwarding of GiB-scale
// snapshots.
func openFSMSnapshotPayloadReader(path string) (io.ReadCloser, error) {
	// Open before stat: eliminates the TOCTOU window between path lookup and
	// open; file size is obtained via fstat on the open fd.
	f, err := os.Open(path)
	if err != nil {
		return nil, statFSMFileError(err)
	}
	return openFSMPayloadFromFD(f)
}

// openFSMSnapshotFile opens the .fsm file at path and returns the *os.File.
// Used by callers that need to control the lock scope separately from the stat
// (e.g. engine.openFSMPayloadLocked).
func openFSMSnapshotFile(path string) (*os.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, statFSMFileError(err)
	}
	return f, nil
}

// openFSMPayloadFromFD wraps an already-open .fsm file descriptor in a
// ReadCloser scoped to the payload bytes (file size minus the 4-byte CRC
// footer). The size is obtained via fstat on the open fd (no path lookup).
// On any error the file is closed before returning.
func openFSMPayloadFromFD(f *os.File) (io.ReadCloser, error) {
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, errors.WithStack(err)
	}
	if info.Size() < fsmMinFileSize {
		_ = f.Close()
		return nil, errors.WithStack(ErrFSMSnapshotTooSmall)
	}
	return &limitedReadCloser{
		Reader: io.LimitReader(f, info.Size()-fsmFooterSize),
		Closer: f,
	}, nil
}

// statFSMFileError converts an os.Stat error to the appropriate typed error.
func statFSMFileError(err error) error {
	if os.IsNotExist(err) {
		return errors.WithStack(ErrFSMSnapshotNotFound)
	}
	return errors.WithStack(err)
}

// readFSMSnapshotPayload reads the .fsm file payload (all bytes except the
// 4-byte CRC footer) into memory, verifying the CRC32C footer before returning.
// Used by the Phase 1 bridge mode in Dispatch to reconstruct the full FSM bytes
// for legacy receivers.
//
// Memory note: each call allocates up to fsmMaxInMemPayload (1 GiB). Concurrent
// callers (e.g. multiple dispatch workers) can each hold that budget simultaneously.
// Prefer openFSMSnapshotPayloadReader (the streaming path) when available — the
// engine registers SetFSMPayloadOpener so this in-memory path is only reached
// for legacy receivers that predate Phase 2 or when the opener is not wired.
func readFSMSnapshotPayload(path string) ([]byte, error) {
	// Open before stat: eliminates the TOCTOU window between path lookup and
	// open so size and content are guaranteed to be from the same inode.
	f, err := os.Open(path)
	if err != nil {
		return nil, statFSMFileError(err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if info.Size() < fsmMinFileSize {
		return nil, errors.WithStack(ErrFSMSnapshotTooSmall)
	}

	payloadSize := info.Size() - fsmFooterSize
	if payloadSize > fsmMaxInMemPayload {
		return nil, errors.Wrapf(ErrFSMSnapshotTooLarge,
			"payload %d bytes exceeds limit %d; use streaming path instead", payloadSize, fsmMaxInMemPayload)
	}
	data := make([]byte, payloadSize)
	h := crc32.New(crc32cTable)
	tr := io.TeeReader(io.LimitReader(f, payloadSize), h)
	if _, err := io.ReadFull(tr, data); err != nil {
		return nil, errors.WithStack(err)
	}

	var footer uint32
	if err := binary.Read(f, binary.BigEndian, &footer); err != nil {
		return nil, errors.WithStack(err)
	}
	if h.Sum32() != footer {
		return nil, errors.Wrapf(ErrFSMSnapshotFileCRC, "path=%s", path)
	}
	return data, nil
}

// cleanupStaleFSMSnaps removes orphaned .fsm.tmp files and .fsm files that
// have no matching live snap token. Also verifies CRC of retained files unless
// disableStartupCRCCheck is set.
//
// Steps:
//  1. Remove all *.fsm.tmp (crash orphans).
//  2. Enumerate live snap indexes from *.snap files in snapDir.
//  3. Remove any .fsm file whose index has no matching live snap.
//  4. For each remaining .fsm, call verifyFSMSnapshotFile; remove on ErrFSMSnapshotFileCRC.
func cleanupStaleFSMSnaps(snapDir, fsmSnapDir string, disableStartupCRCCheck bool) error {
	if err := os.MkdirAll(fsmSnapDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	if err := removeFSMTmpOrphans(fsmSnapDir); err != nil {
		return err
	}

	liveIndexes, err := collectLiveSnapIndexes(snapDir)
	if err != nil {
		return err
	}
	if liveIndexes == nil {
		// snapDir does not exist: cannot determine the authoritative live token
		// set. Skip FSM orphan removal to avoid deleting all .fsm files based
		// on incomplete information (e.g. misconfigured path or first-boot race).
		slog.Warn("snapshot directory not found; skipping FSM orphan cleanup", "snap_dir", snapDir)
		return nil
	}

	return removeStaleFSMFiles(fsmSnapDir, liveIndexes, disableStartupCRCCheck)
}

// prepareFSMSnapshotWrite frees space before writing a new large .fsm payload.
// It keeps the newest prior verified snap/fsm pair so a failed write still
// leaves a restartable snapshot, then removes older pairs and older unpaired
// .fsm files. Runtime prewrite cleanup intentionally leaves *.fsm.tmp alone:
// local snapshot writers use that suffix for active temp files, and startup
// cleanup owns crash leftovers. Success-path purgeOldSnapshotFiles runs after
// raft publishes the new token; this prewrite pass prevents ENOSPC before that
// success path can run.
func prepareFSMSnapshotWrite(snapDir, fsmSnapDir string, nextIndex uint64) error {
	return prepareFSMSnapshotWriteProtected(snapDir, fsmSnapDir, nextIndex, nil)
}

func prepareFSMSnapshotWriteProtected(
	snapDir string,
	fsmSnapDir string,
	nextIndex uint64,
	protectedIndexes map[uint64]bool,
) error {
	if fsmSnapDir == "" || nextIndex == 0 {
		return nil
	}
	if err := os.MkdirAll(fsmSnapDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}

	var combined error
	if snapDir == "" {
		combined = errors.CombineErrors(combined, syncDirIfExists(fsmSnapDir))
		return errors.WithStack(combined)
	}
	combined = errors.CombineErrors(combined, purgeOlderSnapshotPairsBeforeWrite(snapDir, fsmSnapDir, nextIndex, protectedIndexes))
	combined = errors.CombineErrors(combined, syncDirIfExists(snapDir))
	combined = errors.CombineErrors(combined, syncDirIfExists(fsmSnapDir))
	return errors.WithStack(combined)
}

type snapFileCandidate struct {
	name       string
	index      uint64
	restorable bool
	walValid   bool
	tokenCRC   uint32
}

type prewriteSnapshotRetention struct {
	keep            map[string]bool
	restorableFloor uint64
}

func purgeOlderSnapshotPairsBeforeWrite(
	snapDir string,
	fsmSnapDir string,
	nextIndex uint64,
	protectedIndexes map[uint64]bool,
) error {
	if snapDir == "" {
		return nil
	}
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithStack(err)
	}

	walValidIndexes, err := prewriteWALSnapshotIndexes(snapDir)
	if err != nil {
		return errors.WithStack(err)
	}
	candidates := collectPrewriteSnapCandidates(entries, snapDir, fsmSnapDir, nextIndex, walValidIndexes)
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].index == candidates[j].index {
			return candidates[i].name < candidates[j].name
		}
		return candidates[i].index < candidates[j].index
	})

	retention := keepVerifiedPrewriteSnapshots(fsmSnapDir, candidates)
	for _, candidate := range candidates {
		if protectedIndexes[candidate.index] {
			retention.keep[candidate.name] = true
		}
	}
	var combined error
	combined = errors.CombineErrors(combined, purgeUnretainedPrewriteSnapshots(snapDir, fsmSnapDir, candidates, retention))
	combined = errors.CombineErrors(combined, removePrewriteFSMOrphansBeforeIndex(
		snapDir,
		fsmSnapDir,
		protectedIndexes,
		nextIndex,
	))
	return errors.WithStack(combined)
}

func purgeUnretainedPrewriteSnapshots(
	snapDir string,
	fsmSnapDir string,
	candidates []snapFileCandidate,
	retention prewriteSnapshotRetention,
) error {
	var combined error
	if len(candidates) > prewriteSnapKeep {
		for _, candidate := range candidates {
			if retention.keep[candidate.name] {
				continue
			}
			var err error
			if retainedPrewriteSnapshotIndex(candidates, retention, candidate.index) {
				err = purgeSnapFile(snapDir, candidate.name)
			} else {
				err = purgeSnapPair(snapDir, fsmSnapDir, candidate.name)
			}
			if err != nil {
				combined = errors.CombineErrors(combined, err)
			}
		}
	}
	return errors.WithStack(combined)
}

func retainedPrewriteSnapshotIndex(candidates []snapFileCandidate, retention prewriteSnapshotRetention, index uint64) bool {
	for _, candidate := range candidates {
		if candidate.index == index && retention.keep[candidate.name] {
			return true
		}
	}
	return false
}

func removePrewriteFSMOrphansBeforeIndex(
	snapDir string,
	fsmSnapDir string,
	protectedIndexes map[uint64]bool,
	nextIndex uint64,
) error {
	liveIndexes, err := collectLiveSnapIndexes(snapDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if liveIndexes == nil {
		return nil
	}
	return removeStaleFSMFilesBelowIndex(fsmSnapDir, liveIndexes, protectedIndexes, nextIndex)
}

func keepRestorablePrewriteSnapshots(candidates []snapFileCandidate) prewriteSnapshotRetention {
	retention := prewriteSnapshotRetention{
		keep: make(map[string]bool, prewriteSnapKeep),
	}
	walFiltered := prewriteCandidatesHaveWALFilter(candidates)
	if walFiltered {
		keepNewestMatchingPrewriteSnapshots(candidates, &retention, prewriteSnapKeep, func(candidate snapFileCandidate) bool {
			return candidate.restorable && candidate.walValid
		})
		if len(retention.keep) == 0 {
			keepNewestMatchingPrewriteSnapshots(candidates, &retention, prewriteSnapKeep, func(candidate snapFileCandidate) bool {
				return candidate.walValid
			})
			keepNewestMatchingPrewriteSnapshots(candidates, &retention, prewriteSnapKeep+1, func(candidate snapFileCandidate) bool {
				return candidate.restorable
			})
		}
	} else {
		keepNewestMatchingPrewriteSnapshots(candidates, &retention, prewriteSnapKeep, func(candidate snapFileCandidate) bool {
			return candidate.restorable
		})
	}
	if len(retention.keep) == 0 && len(candidates) > 0 {
		retention.keep[candidates[len(candidates)-1].name] = true
	}
	return retention
}

func keepVerifiedPrewriteSnapshots(fsmSnapDir string, candidates []snapFileCandidate) prewriteSnapshotRetention {
	retention := keepRestorablePrewriteSnapshots(candidates)
	if fsmSnapDir == "" || len(candidates) <= prewriteSnapKeep {
		return retention
	}
	for {
		if !invalidateUnverifiedRetainedPrewriteSnapshots(fsmSnapDir, candidates, retention) {
			return retention
		}
		retention = keepRestorablePrewriteSnapshots(candidates)
		if !retentionHasRestorable(candidates, retention) {
			return keepAllPrewriteSnapshots(candidates)
		}
	}
}

func invalidateUnverifiedRetainedPrewriteSnapshots(
	fsmSnapDir string,
	candidates []snapFileCandidate,
	retention prewriteSnapshotRetention,
) bool {
	invalidated := false
	for i := range candidates {
		candidate := &candidates[i]
		if !candidate.restorable || !retention.keep[candidate.name] || !retainedPrewriteSnapshotPrunesOlder(candidates, retention, *candidate) {
			continue
		}
		if verifyFSMSnapshotFileWithToken(fsmSnapPath(fsmSnapDir, candidate.index), candidate.tokenCRC, true) == nil {
			continue
		}
		candidate.restorable = false
		invalidated = true
	}
	return invalidated
}

func retainedPrewriteSnapshotPrunesOlder(candidates []snapFileCandidate, retention prewriteSnapshotRetention, retained snapFileCandidate) bool {
	for _, candidate := range candidates {
		if candidate.index >= retained.index || retention.keep[candidate.name] {
			continue
		}
		return true
	}
	return false
}

func retentionHasRestorable(candidates []snapFileCandidate, retention prewriteSnapshotRetention) bool {
	for _, candidate := range candidates {
		if candidate.restorable && retention.keep[candidate.name] {
			return true
		}
	}
	return false
}

func keepAllPrewriteSnapshots(candidates []snapFileCandidate) prewriteSnapshotRetention {
	retention := prewriteSnapshotRetention{keep: make(map[string]bool, len(candidates))}
	for _, candidate := range candidates {
		retention.keep[candidate.name] = true
	}
	return retention
}

func keepNewestMatchingPrewriteSnapshots(
	candidates []snapFileCandidate,
	retention *prewriteSnapshotRetention,
	maxKeep int,
	match func(snapFileCandidate) bool,
) {
	for i := len(candidates) - 1; i >= 0 && len(retention.keep) < maxKeep; i-- {
		if retention.keep[candidates[i].name] || !match(candidates[i]) {
			continue
		}
		retention.keep[candidates[i].name] = true
		if retention.restorableFloor == 0 || candidates[i].index < retention.restorableFloor {
			retention.restorableFloor = candidates[i].index
		}
	}
}

func prewriteCandidatesHaveWALFilter(candidates []snapFileCandidate) bool {
	for _, candidate := range candidates {
		if candidate.walValid {
			return true
		}
	}
	return false
}

var prewriteWALSnapshotIndexes = loadPrewriteWALSnapshotIndexes

func loadPrewriteWALSnapshotIndexes(snapDir string) (map[walSnapshotKey]bool, error) {
	walDir := filepath.Join(filepath.Dir(snapDir), walDirName)
	if !wal.Exist(walDir) {
		return nil, nil
	}
	walSnaps, err := wal.ValidSnapshotEntries(zap.NewNop(), walDir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	indexes := make(map[walSnapshotKey]bool, len(walSnaps))
	for _, snap := range walSnaps {
		if snap.GetIndex() > 0 {
			indexes[walSnapshotKey{term: snap.GetTerm(), index: snap.GetIndex()}] = true
		}
	}
	return indexes, nil
}

type walSnapshotKey struct {
	term  uint64
	index uint64
}

func collectPrewriteSnapCandidates(
	entries []os.DirEntry,
	snapDir string,
	fsmSnapDir string,
	nextIndex uint64,
	walValidIndexes map[walSnapshotKey]bool,
) []snapFileCandidate {
	candidates := make([]snapFileCandidate, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != snapFileExt {
			continue
		}
		term, index := parseSnapFileTermIndex(e.Name())
		if index == 0 || index >= nextIndex {
			continue
		}
		restorable, tokenCRC := fsmSnapshotPairRestorable(snapDir, fsmSnapDir, e.Name(), term, index)
		candidates = append(candidates, snapFileCandidate{
			name:       e.Name(),
			index:      index,
			restorable: restorable,
			walValid:   walValidIndexes == nil || walValidIndexes[walSnapshotKey{term: term, index: index}],
			tokenCRC:   tokenCRC,
		})
	}
	return candidates
}

func fsmSnapshotPairRestorable(snapDir, fsmSnapDir, snapName string, term, index uint64) (bool, uint32) {
	if fsmSnapDir == "" {
		return false, 0
	}
	tok, ok := snapshotTokenFromSnapFile(snapDir, snapName, term, index)
	if !ok {
		return false, 0
	}
	// Prewrite cleanup runs on the snapshot receive hot path before gRPC starts
	// draining payload chunks. Only do a footer/token check here; full-payload
	// CRC remains in the actual restore/open paths.
	return fsmSnapshotFooterMatchesToken(fsmSnapPath(fsmSnapDir, index), tok.CRC32C) == nil, tok.CRC32C
}

func fsmSnapshotFooterMatchesToken(path string, tokenCRC uint32) error {
	f, err := os.Open(path)
	if err != nil {
		return statFSMFileError(err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if info.Size() < fsmMinFileSize {
		return errors.Wrapf(ErrFSMSnapshotTooSmall,
			"file too small: %d bytes (minimum %d)", info.Size(), fsmMinFileSize)
	}
	footer, err := readFSMFooter(f, info.Size())
	if err != nil {
		return err
	}
	if footer != tokenCRC {
		return errors.Wrapf(ErrFSMSnapshotTokenCRC,
			"path=%s footer=%08x token=%08x", path, footer, tokenCRC)
	}
	return nil
}

func snapshotTokenFromSnapFile(snapDir, snapName string, term, index uint64) (snapshotToken, bool) {
	snapshot, err := etcdsnap.Read(zap.NewNop(), filepath.Join(snapDir, snapName))
	if err != nil {
		return snapshotToken{}, false
	}
	if snapshot.GetMetadata().GetTerm() != term || snapshot.GetMetadata().GetIndex() != index || !isSnapshotToken(snapshot.Data) {
		return snapshotToken{}, false
	}
	tok, err := decodeSnapshotToken(snapshot.Data)
	if err != nil || tok.Index != index {
		return snapshotToken{}, false
	}
	return tok, true
}

func removeStaleFSMFilesBelowIndex(
	fsmSnapDir string,
	liveIndexes map[uint64]bool,
	protectedIndexes map[uint64]bool,
	maxIndex uint64,
) error {
	if maxIndex == 0 {
		return nil
	}
	fsmEntries, err := os.ReadDir(fsmSnapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithStack(err)
	}
	for _, e := range fsmEntries {
		if !shouldRemoveStaleFSMBelowIndex(e, liveIndexes, protectedIndexes, maxIndex) {
			continue
		}
		removeWithWarn(filepath.Join(fsmSnapDir, e.Name()), "old orphan fsm snapshot")
	}
	return nil
}

func shouldRemoveStaleFSMBelowIndex(
	entry os.DirEntry,
	liveIndexes map[uint64]bool,
	protectedIndexes map[uint64]bool,
	maxIndex uint64,
) bool {
	if entry.IsDir() || filepath.Ext(entry.Name()) != fsmFileExt {
		return false
	}
	idx, err := strconv.ParseUint(strings.TrimSuffix(entry.Name(), fsmFileExt), 16, 64)
	return err == nil && idx < maxIndex && !liveIndexes[idx] && !protectedIndexes[idx]
}

func removeFSMTmpOrphans(fsmSnapDir string) error {
	// Use os.ReadDir + strings.HasSuffix instead of filepath.Glob to avoid
	// misinterpretation of special characters (e.g. '[', ']') in fsmSnapDir
	// that glob treats as pattern syntax.
	entries, err := os.ReadDir(fsmSnapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithStack(err)
	}
	var combined error
	for _, e := range entries {
		stage := strings.HasSuffix(e.Name(), fsmTmpFileSuffix) || strings.HasPrefix(e.Name(), restartHeaderFile+".tmp-")
		if !e.IsDir() && stage {
			if removeErr := os.Remove(filepath.Join(fsmSnapDir, e.Name())); removeErr != nil && !os.IsNotExist(removeErr) {
				combined = errors.CombineErrors(combined, errors.WithStack(removeErr))
			}
		}
	}
	return errors.WithStack(combined)
}

func collectLiveSnapIndexes(snapDir string) (map[uint64]bool, error) {
	snapEntries, err := os.ReadDir(snapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, errors.WithStack(err)
	}
	liveIndexes := make(map[uint64]bool, len(snapEntries))
	for _, e := range snapEntries {
		if !e.IsDir() && filepath.Ext(e.Name()) == snapFileExt {
			if idx := parseSnapFileIndex(e.Name()); idx > 0 {
				liveIndexes[idx] = true
			}
		}
	}
	return liveIndexes, nil
}

func removeStaleFSMFiles(fsmSnapDir string, liveIndexes map[uint64]bool, disableStartupCRCCheck bool) error {
	fsmEntries, err := os.ReadDir(fsmSnapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithStack(err)
	}
	for _, e := range fsmEntries {
		if e.IsDir() || filepath.Ext(e.Name()) != fsmFileExt {
			continue
		}
		removeStaleFSMFile(fsmSnapDir, e.Name(), liveIndexes, disableStartupCRCCheck)
	}
	return nil
}

func removeStaleFSMFile(fsmSnapDir, name string, liveIndexes map[uint64]bool, disableStartupCRCCheck bool) {
	idx, err := strconv.ParseUint(strings.TrimSuffix(name, fsmFileExt), 16, 64)
	if err != nil {
		return
	}
	fsmPath := filepath.Join(fsmSnapDir, name)
	if !liveIndexes[idx] {
		removeWithWarn(fsmPath, "orphan fsm snapshot")
		return
	}
	if disableStartupCRCCheck {
		return
	}
	if verifyErr := verifyFSMSnapshotFile(fsmPath, 0); verifyErr != nil && !errors.Is(verifyErr, ErrFSMSnapshotNotFound) {
		slog.Warn("removing invalid fsm snapshot", "path", fsmPath, "error", verifyErr)
		removeWithWarn(fsmPath, "invalid fsm snapshot")
	}
}

func removeWithWarn(path, label string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		slog.Warn("failed to remove "+label, "path", path, "error", err)
	}
}

// purgeOldSnapshotFiles removes old .snap and .fsm files in tandem, keeping the
// newest defaultMaxSnapFiles pairs. The .snap file is always deleted before its
// corresponding .fsm file so that no live token can reference a deleted .fsm.
//
// A crash between snap-remove and fsm-remove leaves a .fsm with no token:
// treated as an orphan on next startup by cleanupStaleFSMSnaps.
func purgeOldSnapshotFiles(snapDir, fsmSnapDir string) error {
	return purgeOldSnapshotFilesProtected(snapDir, fsmSnapDir, nil)
}

func purgeOldSnapshotFilesProtected(snapDir, fsmSnapDir string, protected map[uint64]bool) error {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithStack(err)
	}

	snaps := collectSnapNames(entries)
	if len(snaps) == 0 {
		return nil
	}
	// Sort explicitly: os.ReadDir returns lexicographic order on most systems,
	// but relying on that implicitly is fragile. Snap filenames are zero-padded
	// hex, so lexicographic == chronological order (oldest first).
	sort.Strings(snaps)

	maxKeep := retainedSnapshotFileLimit(snaps, fsmSnapDir)
	if len(snaps) <= maxKeep {
		return nil
	}
	var combined error
	for _, name := range snaps[:len(snaps)-maxKeep] {
		if protected[parseSnapFileIndex(name)] {
			continue
		}
		if err := purgeSnapPair(snapDir, fsmSnapDir, name); err != nil {
			combined = errors.CombineErrors(combined, err)
		}
	}

	combined = errors.CombineErrors(combined, syncDirIfExists(snapDir))
	combined = errors.CombineErrors(combined, syncDirIfExists(fsmSnapDir))
	return errors.WithStack(combined)
}

func retainedSnapshotFileLimit(snaps []string, fsmSnapDir string) int {
	maxKeep := defaultMaxSnapFiles
	if maxKeep < 1 {
		maxKeep = 1
	}
	if maxKeep > len(snaps) {
		maxKeep = len(snaps)
	}
	if fsmSnapDir == "" {
		return maxKeep
	}
	budget := maxRetainedFSMSnapshotBytes()
	if budget <= 0 {
		return maxKeep
	}
	for maxKeep > 1 && retainedFSMSnapshotBytes(snaps[len(snaps)-maxKeep:], fsmSnapDir) > budget {
		maxKeep--
	}
	return maxKeep
}

func maxRetainedFSMSnapshotBytes() int64 {
	raw := strings.TrimSpace(os.Getenv(maxRetainedFSMSnapshotBytesEnvVar))
	if raw == "" {
		return defaultMaxRetainedFSMSnapshotBytes
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		slog.Warn("invalid max retained FSM snapshot bytes; using default",
			"env", maxRetainedFSMSnapshotBytesEnvVar,
			"value", raw,
			"error", err,
		)
		return defaultMaxRetainedFSMSnapshotBytes
	}
	return n
}

func retainedFSMSnapshotBytes(snaps []string, fsmSnapDir string) int64 {
	var total int64
	for _, name := range snaps {
		idx := parseSnapFileIndex(name)
		if idx == 0 {
			continue
		}
		info, err := os.Stat(fsmSnapPath(fsmSnapDir, idx))
		if err != nil {
			continue
		}
		total += info.Size()
	}
	return total
}

func collectSnapNames(entries []os.DirEntry) []string {
	var snaps []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == snapFileExt {
			snaps = append(snaps, e.Name())
		}
	}
	return snaps
}

func purgeSnapPair(snapDir, fsmSnapDir, snapName string) error {
	idx := parseSnapFileIndex(snapName)

	// Remove the .snap file first; skip .fsm removal if snap removal fails.
	if err := purgeSnapFile(snapDir, snapName); err != nil {
		return err
	}

	// Remove the corresponding .fsm file second.
	// Guard fsmSnapDir: when disk offloading is not configured (e.g. unit tests),
	// fsmSnapDir may be empty and fsmSnapPath would return a relative path.
	if idx > 0 && fsmSnapDir != "" {
		fsmPath := fsmSnapPath(fsmSnapDir, idx)
		if removeErr := os.Remove(fsmPath); removeErr != nil && !os.IsNotExist(removeErr) {
			return errors.WithStack(removeErr)
		}
	}
	return nil
}

func purgeSnapFile(snapDir, snapName string) error {
	snapPath := filepath.Join(snapDir, snapName)
	if removeErr := os.Remove(snapPath); removeErr != nil && !os.IsNotExist(removeErr) {
		return errors.WithStack(removeErr)
	}
	return nil
}

func syncDirIfExists(dir string) error {
	if dir == "" {
		return nil
	}
	if err := syncDir(dir); err != nil && !os.IsNotExist(errors.UnwrapAll(err)) {
		return err
	}
	return nil
}
