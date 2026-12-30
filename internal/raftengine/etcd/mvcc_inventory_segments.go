package etcd

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Inspect entries before the baseline decoder projects a rewrite onto the
// retained log. Keep evidence only for committed entries a retry truncates.
func readInventoryWAL(ctx context.Context, dir string) (*baselineWALImage, error) {
	image := newBaselineWALImage()
	image.scanContext = ctx
	image.keepPayloads = true
	image.inventory = &inventoryReplay{}
	image.segmentWitness = sha256.New()
	_, _ = image.segmentWitness.Write([]byte("elastickv/mvcc/wal-physical/v1\x00"))
	retried := make(map[uint64]*raftpb.Entry)
	image.inspectEntry = func(entry *raftpb.Entry) error {
		index, commit := entry.GetIndex(), image.hardState.GetCommit()
		image.inventory.indexes = append(image.inventory.indexes, index)
		if index > commit {
			return nil
		}
		start, _ := slices.BinarySearch(image.entryIndexes, index)
		for _, i := range image.entryIndexes[start:] {
			if i > commit {
				break
			}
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

// Record physical order before rewrites. Native replay checks for gaps
// before later entries can repair them, starting at the last eligible segment.
type inventoryStart struct{ entries, snapshots int }
type inventoryReplay struct {
	stateSegment int
	starts       []inventoryStart
	indexes      []uint64
}

func validateInventorySegmentStart(image *baselineWALImage, snapshot *raftpb.Snapshot) error {
	meta := snapshot.GetMetadata()
	for i := len(image.segmentPaths) - 1; i >= 0; i-- {
		var seq, index uint64
		if _, err := fmt.Sscanf(filepath.Base(image.segmentPaths[i]), "%016x-%016x.wal", &seq, &index); err != nil {
			return errors.WithStack(err)
		}
		if index <= meta.GetIndex() {
			return image.inventory.validateSuffix(image, i, meta)
		}
	}
	return errors.New("no WAL segment covers the selected snapshot")
}

func (r *inventoryReplay) validateSuffix(image *baselineWALImage, segment int, meta *raftpb.SnapshotMetadata) error {
	start := r.starts[segment]
	found := false
	for _, marker := range image.snapshots[start.snapshots:] {
		if marker.GetIndex() != meta.GetIndex() {
			continue
		}
		if marker.GetTerm() != meta.GetTerm() {
			return errors.New("conflicting WAL snapshot term")
		}
		found = true
	}
	if !found {
		return errors.New("snapshot missing from selected WAL segments")
	}
	// Native recovery starts with zero HardState at the selected segment.
	if r.stateSegment < segment && image.hardState.GetCommit() != 0 {
		return errors.New("HardState missing from selected WAL segments")
	}
	return r.validateTail(image, start.entries, meta.GetIndex())
}

func (r *inventoryReplay) validateTail(image *baselineWALImage, offset int, cut uint64) error {
	last := cut
	for _, index := range r.indexes[offset:] {
		if index <= cut {
			continue
		}
		if index-1 > last {
			return errors.New("gap during WAL replay")
		}
		last = index
	}
	if last != image.lastIndex() {
		return errors.New("physical WAL replay and projected tail disagree")
	}
	if last < image.hardState.GetCommit() {
		return errors.New("selected WAL suffix omits committed entries")
	}
	return nil
}
