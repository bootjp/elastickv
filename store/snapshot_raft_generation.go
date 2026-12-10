package store

import (
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type snapshotCandidateTail struct {
	commit uint64
	apply  func(MVCCStore) error
}

func (s *pebbleStore) RestoreRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(MVCCStore) error, complete func() error,
) error {
	if index == 0 || commit < index || len(stamp) == 0 || apply == nil || complete == nil {
		return errors.New("snapshot candidate requires a committed tail and a generation stamp")
	}
	tail := &snapshotCandidateTail{commit: commit, apply: apply}
	return s.restoreSnapshotWithCommit(r, nil, &snapshotRestoreCommit{index: index, stamp: stamp, complete: complete, tail: tail})
}

func (s *pebbleStore) applySnapshotCandidateTail(dir string, tail snapshotCandidateTail) (metadata *pebbleSnapshotMetadata, retErr error) {
	candidate, err := newPebbleStoreInFormat(dir, s.keys, func(candidate *pebbleStore) {
		candidate.log = s.log
		candidate.cipher, candidate.nonceFactory, candidate.activeStorageKeyID = s.cipher, s.nonceFactory, s.activeStorageKeyID
		candidate.storageEnvelopeActive, candidate.storageEnvelopeV2Active = s.storageEnvelopeActive, s.storageEnvelopeV2Active
		candidate.mvccResealEpoch = s.mvccResealEpoch
		candidate.redisKeyIndex = s.redisKeyIndex
		candidate.fsmApplyWriteOpts = pebble.Sync
	})
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, candidate.Close()) }()
	if err := tail.apply(candidate); err != nil {
		return nil, err
	}
	if err := candidate.SetDurableAppliedIndex(tail.commit); err != nil {
		return nil, err
	}
	if err := candidate.SyncRaftStartup(); err != nil {
		return nil, err
	}
	observed, err := readPebbleMetadata(formattedSnapshotMetadata{candidate.db, candidate.keys})
	if err != nil {
		return nil, err
	}
	if !observed.AppliedIndexPresent || observed.AppliedIndex != tail.commit {
		return nil, errors.New("applied index differs from the snapshot candidate commit")
	}
	return &observed, nil
}

type formattedSnapshotMetadata struct {
	source pebbleUint64Getter
	keys   pebbleKeyFormat
}

func (f formattedSnapshotMetadata) Get(key []byte) ([]byte, io.Closer, error) {
	value, closer, err := f.source.Get(f.keys.meta(key))
	return value, closer, errors.WithStack(err)
}

// The generation stamp moves with the FSM. The Raft owner keeps the other
// directory until the canonical WAL and its recovery receipt are durable.
func (s *pebbleStore) exchangeRaftSnapshotGeneration(candidate string, keys pebbleKeyFormat, expected *pebbleSnapshotMetadata) error {
	parent := filepath.Dir(s.dir)
	exchange := filepath.Join(parent, atomicdir.SnapshotGenerationSwapDir)
	if _, err := atomicdir.Lstat(exchange); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("an unresolved FSM snapshot exchange exists"), err)
	}
	if err := atomicdir.RenameSibling(candidate, exchange); err != nil {
		return errors.WithStack(err)
	}
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	if err := s.db.Close(); err != nil {
		return errors.WithStack(err)
	}
	s.db = nil
	if s.cache != nil {
		s.cache.Unref()
		s.cache = nil
	}
	if err := atomicdir.Exchange(s.dir, exchange); err != nil {
		return errors.Join(err, s.reopenStoreDB(s.dir))
	}
	s.keys = keys
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	return s.reloadInstalledSnapshot(expected)
}
