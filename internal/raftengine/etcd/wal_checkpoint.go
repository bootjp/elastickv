package etcd

import (
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/coreos/go-semver/semver"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

// etcd's combined SaveSnap syncs the descriptor file, then records its cut
// in the WAL. Sync the containing directory between these two operations.
// Received WAL replacement installs this backend as the active writer.
type checkpointStorage struct {
	mu          sync.RWMutex
	writer      *wal.WAL
	logger      *zap.Logger
	descriptors checkpointDirectory
	saveMarker  func(*walpb.Snapshot) error
}

func newCheckpointStorage(logger *zap.Logger, w *wal.WAL, root *os.Root) *checkpointStorage {
	return &checkpointStorage{writer: w, logger: logger, descriptors: checkpointDirectory{root}, saveMarker: w.SaveSnapshot}
}

// etcd 3.7 returns from Close before releasing the segment locks if its
// final sync fails. Flush and report that sync separately. Only the retiring
// owner may call this, with no concurrent users or subsequent writes.
func closeCheckpointWAL(w *wal.WAL) error {
	syncErr := w.Sync()
	w.SetUnsafeNoFsync()
	return errors.Join(syncErr, w.Close())
}

// Pin a handle for the successor while its predecessor still owns the
// original inode. Keep it open across close, exchange, and writer installation.
func pinCheckpointSuccessor(storage etcdstorage.Storage, path string) (*os.Root, error) {
	var d checkpointDirectory
	switch s := storage.(type) {
	case *nativeRaftStorage:
		d = s.descriptors
	case *checkpointStorage:
		d = s.descriptors
	default:
		return nil, errors.New("received replacement requires checkpoint directory owner")
	}
	original, err := d.Stat(".")
	if err != nil {
		return nil, errors.Wrap(err, "stat owned checkpoint directory")
	}
	root, err := openOwnedRaftDirectory(path)
	if err != nil {
		return nil, err
	}
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(original, actual) {
		return nil, errors.Join(err, errors.Errorf("checkpoint directory changed at %s", path), root.Close())
	}
	return root, nil
}

func (s *checkpointStorage) SaveSnap(snapshot *raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validateSnapshotFields(snapshot); err != nil {
		return err
	}
	if err := s.descriptors.save(snapshot); err != nil {
		return err
	}
	return s.descriptors.writeMarker(snapshot, s.saveMarker)
}

func (s *checkpointStorage) Release(snapshot *raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.descriptors.release(snapshotIndex(snapshot), s.logger, s.writer)
}

func (d checkpointDirectory) release(index uint64, logger *zap.Logger, writer *wal.WAL) error {
	if err := d.verify(); err != nil {
		return err
	}
	if err := d.releaseSnapDBs(index, logger); err != nil {
		return err
	}
	// Keep the old segment locks if the checkpoint directory moved during cleanup.
	if err := d.verify(); err != nil {
		return err
	}
	if err := writer.ReleaseLockTo(index); err != nil {
		return errors.WithStack(err)
	}
	return d.verify()
}

// Match etcd's best-effort cleanup of older .snap.db files. Both listing
// and removal use the directory owned by this WAL writer.
func (d checkpointDirectory) releaseSnapDBs(index uint64, logger *zap.Logger) error {
	const suffix = ".snap.db"
	entries, err := fs.ReadDir(d.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		hexIndex, ok := strings.CutSuffix(name, suffix)
		if !ok {
			continue
		}
		fileIndex, err := strconv.ParseUint(hexIndex, 16, 64)
		if err != nil {
			logger.Error("failed to parse index from filename", zap.String("path", name), zap.Error(err))
			continue
		}
		if fileIndex < index {
			logger.Info("found orphaned .snap.db file; deleting", zap.String("path", name))
			if err := d.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				logger.Error("failed to remove orphaned .snap.db file", zap.String("path", name), zap.Error(err))
			}
		}
	}
	return nil
}

func (s *checkpointStorage) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return errors.WithStack(s.writer.Save(hs, entries))
}

func (s *checkpointStorage) Sync() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return errors.WithStack(s.writer.Sync())
}

func (s *checkpointStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.descriptors.Close(), s.writer.Close())
}

// Match the native storage version query, which reopens the writer at its
// latest snapshot and has no error return.
func (s *checkpointStorage) MinimalEtcdVersion() *semver.Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.writer.LatestSnapshotEntry()
	if err != nil {
		panic(err)
	}
	w, err := s.writer.Reopen(s.logger, rec)
	if err != nil {
		panic(err)
	}
	s.writer = w
	s.saveMarker = w.SaveSnapshot
	v, err := wal.ReadWALVersion(w)
	if err != nil {
		panic(err)
	}
	return v.MinimalEtcdVersion()
}
