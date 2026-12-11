package etcd

import (
	"path/filepath"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/coreos/go-semver/semver"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

// etcd's combined SaveSnap syncs the descriptor file, then records its cut
// in the WAL. Sync the containing directory between these two operations.
// All checkpoint paths share this backend, including configuration checkpoints.
type checkpointStorage struct {
	mu        sync.RWMutex
	writer    *wal.WAL
	snapshots *snap.Snapshotter
	logger    *zap.Logger
	snapDir   string
}

func newCheckpointStorage(logger *zap.Logger, w *wal.WAL, snapDir string) *checkpointStorage {
	return &checkpointStorage{writer: w, snapshots: snap.New(logger, snapDir), logger: logger, snapDir: snapDir}
}

func (s *checkpointStorage) SaveSnap(snapshot *raftpb.Snapshot) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.saveDescriptor(snapshot); err != nil {
		return err
	}
	if err := baselineSyncDirectory(s.snapDir); err != nil {
		return err
	}
	record := walSnapshotFor(*snapshot)
	return errors.WithStack(s.writer.SaveSnapshot(&record))
}

func (s *checkpointStorage) saveDescriptor(snapshot *raftpb.Snapshot) error {
	if isSnapshotToken(snapshot.GetData()) {
		path := filepath.Join(s.snapDir, formatSnapName(snapshot.GetMetadata().GetTerm(), snapshotIndex(snapshot)))
		absent, err := pathAbsent(path + pipelineSnapshotBackupSuffix)
		if err != nil {
			return err
		}
		if !absent {
			return stageNormalizedToken(path, snapshot)
		}
	}
	return errors.WithStack(s.snapshots.SaveSnap(snapshot))
}

func (s *checkpointStorage) Release(snapshot *raftpb.Snapshot) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.writer.ReleaseLockTo(snapshotIndex(snapshot)); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(s.snapshots.ReleaseSnapDBs(snapshot))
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
	return errors.WithStack(s.writer.Close())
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
	v, err := wal.ReadWALVersion(w)
	if err != nil {
		panic(err)
	}
	return v.MinimalEtcdVersion()
}
