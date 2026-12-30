package etcd

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Inspect entries before the baseline decoder projects a rewrite onto the
// retained log. Keep evidence only for committed entries a retry truncates.
func readInventoryWAL(dir string) (*baselineWALImage, error) {
	image := newBaselineWALImage()
	image.keepPayloads = true
	image.segmentWitness = sha256.New()
	_, _ = image.segmentWitness.Write([]byte("elastickv/mvcc/wal-physical/v1\x00"))
	retried := make(map[uint64]*raftpb.Entry)
	image.inspectEntry = func(entry *raftpb.Entry) error {
		index, commit := entry.GetIndex(), image.hardState.GetCommit()
		if index > commit {
			return nil
		}
		for i := index; i <= commit && image.entries[i] != nil; i++ {
			retried[i] = image.entries[i]
		}
		if previous := retried[index]; previous != nil && !proto.Equal(previous, entry) {
			return errors.New("WAL replaces a committed entry")
		}
		return nil
	}
	if err := readBaselineSegments(dir, image); err != nil {
		return nil, err
	}
	image.inspectEntry = nil
	return image, nil
}

// etcd's selectWALFiles needs a segment starting at or before the chosen
// snapshot, including index zero when recovery starts without a snapshot.
func validateInventorySegmentStart(image *baselineWALImage, snapshot *raftpb.Snapshot) error {
	for _, path := range image.segmentPaths {
		var seq, index uint64
		if _, err := fmt.Sscanf(filepath.Base(path), "%016x-%016x.wal", &seq, &index); err != nil {
			return errors.WithStack(err)
		}
		if index <= snapshot.GetMetadata().GetIndex() {
			return nil
		}
	}
	return errors.New("no WAL segment covers the selected snapshot")
}
