package etcd

import (
	"context"
	"path/filepath"
	"strconv"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// saveMVCCJournalSnapshot publishes a local checkpoint of an already
// committed entry. A received snapshot that advances beyond Commit needs
// a joint FSM/WAL replacement and cannot use this path.
func (s *nativeRaftStorage) saveMVCCJournalSnapshot(snapshot *raftpb.Snapshot) error {
	j := s.mvccJournal
	if j.pending {
		return errors.New("WAL journal has an unresolved preparation")
	}
	if _, err := mvccCheckpointOffset(j.current.Boundary, j.log, snapshot); err != nil {
		return err
	}
	// A checkpoint may release the old interval. Verify it before writing
	// a new marker, including any bytes the new window would no longer cover.
	if j.current.Version == mvccWALV2 {
		if err := s.verifyBeforeWALChangeLocked(context.Background()); err != nil {
			return err
		}
	}
	if err := s.persistRaftSnapshotFile(snapshot); err != nil {
		return err
	}
	ctx := context.Background()
	p, err := j.prepareCheckpoint(ctx, snapshot)
	if err != nil {
		return err
	}
	if err := j.applyPreparation(ctx, p, func() error { return s.writeRaftSnapshotMarker(snapshot) }, s.Storage.Sync); err != nil {
		return err
	}
	s.resetScrubLocked()
	return nil
}

func mvccCheckpointOffset(before mvccWALRecoveryBoundary, entries []*raftpb.Entry, snapshot *raftpb.Snapshot) (uint64, error) {
	meta := snapshot.GetMetadata()
	index := meta.GetIndex()
	if index <= before.SnapshotIndex || index > before.Commit || meta.GetConfState() == nil {
		return 0, errors.New("local WAL checkpoint must advance within the committed interval")
	}
	offset := index - before.SnapshotIndex
	if offset > uint64(len(entries)) || entries[offset-1].GetTerm() != meta.GetTerm() {
		return 0, errors.New("local WAL checkpoint term does not match the committed entry")
	}
	if isSnapshotToken(snapshot.GetData()) {
		token, err := decodeSnapshotToken(snapshot.GetData())
		if err != nil {
			return 0, err
		}
		if token.Index != index {
			return 0, errors.New("local WAL checkpoint token has a different index")
		}
	}
	return offset, nil
}

func (j *mvccWALJournal) prepareCheckpoint(ctx context.Context, snapshot *raftpb.Snapshot) (mvccWALPreparation, error) {
	p, err := j.nextPreparation()
	if err != nil {
		return p, err
	}
	p.Snapshot, err = proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
	if err != nil {
		return p, errors.WithStack(err)
	}
	p.After, err = projectMVCCCheckpoint(
		ctx, j.dir, filepath.Join(j.dir, walDirName), j.current.Boundary, j.log, snapshot,
	)
	if err != nil {
		return p, err
	}
	p.Tag, err = j.tagPreparation(p)
	return p, err
}

func projectMVCCCheckpoint(ctx context.Context, dir, walDir string, before mvccWALRecoveryBoundary,
	entries []*raftpb.Entry, snapshot *raftpb.Snapshot,
) (mvccWALRecoveryBoundary, error) {
	after := before.logical()
	offset, err := mvccCheckpointOffset(before, entries, snapshot)
	if err != nil {
		return after, err
	}
	actual, err := snap.Read(zap.NewNop(), filepath.Join(dir, snapDirName, raftSnapshotFileName(snapshot)))
	if err != nil {
		return after, errors.WithStack(err)
	}
	if !proto.Equal(actual, snapshot) {
		return after, errors.New("local snapshot file differs from the prepared checkpoint")
	}
	wal, err := readActiveMVCCWAL(walDir, before.FirstSegment)
	if err != nil {
		return after, err
	}
	after.BaseDigest, err = digestMVCCWALBase(ctx, dir, wal.metadata, actual)
	if err != nil {
		return after, err
	}
	after.SnapshotIndex, after.SnapshotTerm = snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm()
	after.Last = after.SnapshotIndex
	return after, after.hashEntries(ctx, entries[offset:])
}

// checkpointFirstSegment uses etcd's snapshot WAL search rule: start in the
// last segment whose initial index is at or before the snapshot index.
func checkpointFirstSegment(walDir, previous string, index uint64) (string, error) {
	names, err := scanWALSegmentNames(walDir, true)
	if err != nil {
		return "", err
	}
	for i := len(names) - 1; i >= 0 && names[i] >= previous; i-- {
		name := names[i]
		start, err := strconv.ParseUint(name[17:33], 16, 64) // validated by scanWALSegmentNames
		if err != nil {
			return "", errors.WithStack(err)
		}
		if start <= index {
			return name, nil
		}
	}
	return "", errors.New("no WAL segment covers the authenticated checkpoint")
}
