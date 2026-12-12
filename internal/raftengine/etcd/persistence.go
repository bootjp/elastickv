package etcd

import (
	"bufio"
	"encoding/binary"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	stateFileName          = "etcd-raft-state.bin"
	stateFileVersion       = uint32(1)
	metadataFileName       = "etcd-raft-meta.bin"
	metadataFileVersion    = uint32(1)
	entriesFileName        = "etcd-raft-entries.bin"
	entriesFileVersion     = uint32(1)
	snapshotDataFileName   = "etcd-fsm-snapshot.bin"
	defaultDirPerm         = 0o755
	defaultFilePerm        = 0o600
	maxPersistedEntries    = uint32(1 << 20)
	entryCapacityCap       = uint32(1024)
	persistedEntryHeadroom = uint32(1 << 20)
	// Leave room for raftpb.Entry metadata above the current 64 MiB transport
	// and command payload budget so persistence does not reject commands that the
	// write path already accepted.
	maxPersistedEntryMessage = uint32(internalutil.GRPCMaxMessageBytes) + persistedEntryHeadroom
	maxPersistedSnapshotMeta = uint32(1 << 20)
	// Legacy monolithic snapshots may include a full FSM export produced by the
	// previous HashiCorp raft path, which allowed values up to 256 MiB.
	maxPersistedLegacySnapshot = maxPersistedSnapshotMeta + uint32(256<<20)
	maxPersistedHardState      = uint32(1 << 20)
)

var (
	stateFileMagic    = [4]byte{'E', 'K', 'V', 'R'}
	metadataFileMagic = [4]byte{'E', 'K', 'V', 'M'}
	entriesFileMagic  = [4]byte{'E', 'K', 'V', 'W'}
)

type persistedState struct {
	HardState raftpb.HardState
	Snapshot  raftpb.Snapshot
	Entries   []raftpb.Entry
}

type fileFormat struct {
	magic   [4]byte
	version uint32
}

func stateFilePath(dataDir string) string {
	return filepath.Join(dataDir, stateFileName)
}

func metadataFilePath(dataDir string) string {
	return filepath.Join(dataDir, metadataFileName)
}

func entriesFilePath(dataDir string) string {
	return filepath.Join(dataDir, entriesFileName)
}

func snapshotDataFilePath(dataDir string) string {
	return filepath.Join(dataDir, snapshotDataFileName)
}

func loadStateFiles(dataDir string) (persistedState, error) {
	state, err := loadMetadataFile(metadataFilePath(dataDir))
	if err != nil {
		return persistedState{}, err
	}
	entries, err := loadEntriesFile(entriesFilePath(dataDir))
	if err != nil && !os.IsNotExist(errors.UnwrapAll(err)) {
		return persistedState{}, err
	}
	state.Entries = entries
	return state, nil
}

func cleanupReplaceTempFiles(dataDir string) error {
	return cleanupOwnedTempFiles(dataDir, stateFileName+".tmp-", metadataFileName+".tmp-",
		entriesFileName+".tmp-", snapshotDataFileName+".tmp-", peersFileName+".tmp-")
}

// Pin the directory named by the owner before enumerating or mutating it.
// OpenRoot alone follows a symlink in its final component.
func openOwnedRaftDirectory(path string) (*os.Root, error) {
	expected, err := baselineLstat(path)
	if err != nil {
		return nil, err
	}
	if !expected.IsDir() {
		return nil, errors.Wrapf(ErrOfflineBaseline, "expected owned directory at %s", path)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(expected, actual) {
		return nil, errors.Join(err, errors.Wrapf(ErrOfflineBaseline, "directory changed at %s", path), root.Close())
	}
	return root, nil
}

func openOwnedRaftChild(parent *os.Root, name string) (*os.Root, error) {
	expected, err := parent.Lstat(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !expected.IsDir() {
		return nil, errors.Wrapf(ErrOfflineBaseline, "expected owned child directory at %s", name)
	}
	child, err := parent.OpenRoot(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	actual, err := child.Stat(".")
	if err != nil || !os.SameFile(expected, actual) {
		return nil, errors.Join(err, errors.Wrapf(ErrOfflineBaseline, "child directory changed at %s", name), child.Close())
	}
	return child, nil
}

func mkdirOwnedRaftChild(parent *os.Root, name string, perm os.FileMode) (*os.Root, error) {
	if err := parent.Mkdir(name, perm); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, errors.WithStack(err)
	}
	return openOwnedRaftChild(parent, name)
}

// Create missing components relative to the nearest existing directory.
func ensureOwnedRaftDirectory(path string, perm os.FileMode) (*os.Root, error) {
	path = filepath.Clean(path)
	root, err := openOwnedRaftDirectory(path)
	parentPath := filepath.Dir(path)
	if !errors.Is(err, os.ErrNotExist) || parentPath == path {
		return root, err
	}
	parent, err := ensureOwnedRaftDirectory(parentPath, perm)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	return mkdirOwnedRaftChild(parent, filepath.Base(path), perm)
}

func cleanupOwnedTempFiles(dir string, prefixes ...string) error {
	root, err := openOwnedRaftDirectory(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	var combined error
	for _, prefix := range prefixes {
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), prefix) {
				continue
			}
			if !entry.Type().IsRegular() {
				combined = errors.CombineErrors(combined, errors.Errorf("unexpected temporary file type at %s", entry.Name()))
				continue
			}
			if err := root.Remove(entry.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
				combined = errors.CombineErrors(combined, err)
			}
		}
	}
	return errors.WithStack(combined)
}

func loadMetadataFile(path string) (persistedState, error) {
	file, err := os.Open(path)
	if err != nil {
		return persistedState{}, errors.WithStack(err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	if err := readVersionedHeader(reader, fileFormat{magic: metadataFileMagic, version: metadataFileVersion}, "etcd raft metadata"); err != nil {
		return persistedState{}, err
	}

	var state persistedState
	if err := readMessage(reader, &state.HardState, maxPersistedHardState, "hard state"); err != nil {
		return persistedState{}, err
	}
	if err := readMessage(reader, &state.Snapshot, maxPersistedSnapshotMeta, "snapshot metadata"); err != nil {
		return persistedState{}, err
	}
	state.Snapshot.Data = nil
	return state, nil
}

func loadEntriesFile(path string) ([]raftpb.Entry, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	if err := readVersionedHeader(reader, fileFormat{magic: entriesFileMagic, version: entriesFileVersion}, "etcd raft entries"); err != nil {
		return nil, err
	}

	entries := make([]raftpb.Entry, 0)
	for {
		var entry raftpb.Entry
		ok, err := readOptionalMessage(reader, &entry, maxPersistedEntryMessage, "entry")
		if err != nil {
			return nil, err
		}
		if !ok {
			return entries, nil
		}
		entries = append(entries, entry)
		if len(entries) > int(maxPersistedEntries) {
			return nil, errors.WithStack(errors.Newf("persisted entry count %d exceeds limit %d", len(entries), maxPersistedEntries))
		}
	}
}

func loadStateFile(path string) (persistedState, error) {
	file, err := os.Open(path)
	if err != nil {
		return persistedState{}, errors.WithStack(err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	if err := readVersionedHeader(reader, fileFormat{magic: stateFileMagic, version: stateFileVersion}, "etcd raft state"); err != nil {
		return persistedState{}, err
	}

	var state persistedState
	if err := readMessage(reader, &state.HardState, maxPersistedHardState, "hard state"); err != nil {
		return persistedState{}, err
	}
	if err := readMessage(reader, &state.Snapshot, maxPersistedLegacySnapshot, "snapshot"); err != nil {
		return persistedState{}, err
	}

	entryCount, err := readU32(reader)
	if err != nil {
		return persistedState{}, err
	}
	if entryCount > maxPersistedEntries {
		return persistedState{}, errors.WithStack(errors.Newf("persisted entry count %d exceeds limit %d", entryCount, maxPersistedEntries))
	}
	state.Entries = make([]raftpb.Entry, 0, minEntryCapacity(entryCount))
	for range entryCount {
		var entry raftpb.Entry
		if err := readMessage(reader, &entry, maxPersistedEntryMessage, "entry"); err != nil {
			return persistedState{}, err
		}
		state.Entries = append(state.Entries, entry)
	}

	return state, nil
}

func newMemoryStorage(state persistedState) (raftMemoryStorage, error) {
	if err := validateSnapshotFields(&state.Snapshot); err != nil {
		return nil, err
	}
	storage := newTrackedMemoryStorage()
	if !etcdraft.IsEmptySnap(&state.Snapshot) {
		if err := storage.ApplySnapshot(&state.Snapshot); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	if !etcdraft.IsEmptyHardState(&state.HardState) {
		if err := storage.SetHardState(&state.HardState); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	if len(state.Entries) > 0 {
		if err := storage.Append(entryPointers(state.Entries)); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	return storage, nil
}

func entryPointers(entries []raftpb.Entry) []*raftpb.Entry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*raftpb.Entry, 0, len(entries))
	for _, entry := range entries {
		entryCopy := entry
		out = append(out, &entryCopy)
	}
	return out
}

func writeU32(w io.Writer, v uint32) error {
	return errors.WithStack(binary.Write(w, binary.BigEndian, v))
}

func writeU64(w io.Writer, v uint64) error {
	return errors.WithStack(binary.Write(w, binary.BigEndian, v))
}

func readU32(r io.Reader) (uint32, error) {
	var v uint32
	if err := binary.Read(r, binary.BigEndian, &v); err != nil {
		return 0, errors.WithStack(err)
	}
	return v, nil
}

func writeU8(w io.Writer, v uint8) error {
	return errors.WithStack(binary.Write(w, binary.BigEndian, v))
}

func readU8(r io.Reader) (uint8, error) {
	var v uint8
	if err := binary.Read(r, binary.BigEndian, &v); err != nil {
		return 0, errors.WithStack(err)
	}
	return v, nil
}

func readU64(r io.Reader) (uint64, error) {
	var v uint64
	if err := binary.Read(r, binary.BigEndian, &v); err != nil {
		return 0, errors.WithStack(err)
	}
	return v, nil
}

func readVersionedHeader(r io.Reader, format fileFormat, kind string) error {
	var actual [4]byte
	if _, err := io.ReadFull(r, actual[:]); err != nil {
		return errors.WithStack(err)
	}
	if actual != format.magic {
		return errors.WithStack(errors.Newf("invalid %s magic", kind))
	}

	got, err := readU32(r)
	if err != nil {
		return err
	}
	if got != format.version {
		return errors.WithStack(errors.Newf("unsupported %s version %d", kind, got))
	}
	return nil
}

func writeVersionedHeader(w io.Writer, format fileFormat) error {
	if _, err := w.Write(format.magic[:]); err != nil {
		return errors.WithStack(err)
	}
	return writeU32(w, format.version)
}

func uint32Len(n int) (uint32, error) {
	if n < 0 || n > math.MaxUint32 {
		return 0, errors.New("length exceeds uint32")
	}
	return uint32(n), nil
}

func minEntryCapacity(entryCount uint32) int {
	// Keep the initial slice modest even after count validation so a truncated or
	// adversarial file does not force a large allocation before the entry bodies
	// themselves are validated and read.
	if entryCount > entryCapacityCap {
		return int(entryCapacityCap)
	}
	return int(entryCount)
}

func replaceFile(path string, write func(io.Writer) error) (err error) {
	dir := filepath.Dir(path)
	// Create the replacement file in the destination directory so the final
	// rename stays on the same filesystem and remains atomic.
	file, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return errors.WithStack(err)
	}
	if err := file.Chmod(defaultFilePerm); err != nil {
		_ = file.Close()
		_ = atomicdir.Remove(file.Name())
		return errors.WithStack(err)
	}
	tmpPath := file.Name()
	closed := false
	renamed := false
	closeFile := func() error {
		if closed {
			return nil
		}
		closed = true
		return errors.WithStack(file.Close())
	}
	defer func() {
		err = errors.CombineErrors(err, closeFile())
		if err != nil && !renamed {
			_ = atomicdir.Remove(tmpPath)
		}
	}()

	if err := write(file); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return errors.WithStack(err)
	}
	if err := closeFile(); err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(tmpPath, path); err != nil {
		return errors.WithStack(err)
	}
	renamed = true
	return syncDir(dir)
}

func writeAndSyncFile(path string, data []byte) error {
	return replaceFile(path, func(w io.Writer) error {
		if _, err := w.Write(data); err != nil {
			return errors.WithStack(err)
		}
		return nil
	})
}

func syncDir(path string) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return syncRaftDirectoryRoot(root)
}

func syncRaftDirectoryRoot(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return errors.WithStack(err)
	}
	defer dir.Close()
	return errors.WithStack(dir.Sync())
}

func readMessage(r io.Reader, msg proto.Message, maxSize uint32, kind string) error {
	ok, err := readOptionalMessage(r, msg, maxSize, kind)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	return nil
}

func readOptionalMessage(r io.Reader, msg proto.Message, maxSize uint32, kind string) (bool, error) {
	size, err := readU32(r)
	if err != nil {
		if errors.Is(errors.UnwrapAll(err), io.EOF) {
			return false, nil
		}
		return false, err
	}
	if size == 0 {
		return true, nil
	}
	if maxSize > 0 && size > maxSize {
		return false, errors.WithStack(errors.Newf("persisted %s size %d exceeds limit %d", kind, size, maxSize))
	}
	raw := make([]byte, size)
	if _, err := io.ReadFull(r, raw); err != nil {
		return false, errors.WithStack(err)
	}
	if err := proto.Unmarshal(raw, msg); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}
