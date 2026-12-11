package etcd

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// A rejected in-place SaveSnap can leave a physical record above commit.
// Once commit passes it, ordinary startup would require its descriptor.
func (r *receivedRecord) removeAbandonedRecord(dir string, image *baselineWALImage) error {
	if r.Replace {
		return nil // Only the inactive sibling could have received the record.
	}
	for i, rec := range image.snapshots {
		if rec.GetIndex() < r.After.Index {
			continue
		}
		if i != len(image.snapshots)-1 || rec.GetIndex() != r.After.Index || rec.GetTerm() != r.After.Term {
			return errors.New("unowned snapshot record in received predecessor")
		}
		s := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{ConfState: rec.ConfState}}
		if _, err := r.selectedRoster(s); err != nil {
			return err
		}
		return r.exchangePredecessor(dir, image)
	}
	return nil
}

func (r *receivedRecord) rollbackStage(dir string) string {
	return filepath.Join(dir, r.Sibling+"-rollback.retained")
}

func (r *receivedRecord) exchangePredecessor(dir string, image *baselineWALImage) error {
	spare := r.rollbackStage(dir)
	if err := r.prepareRollbackStage(dir, spare, image); err != nil {
		return err
	}
	if err := baselineAtomicExchange(filepath.Join(dir, walDirName), spare); err != nil {
		return err
	}
	return baselineSyncDirectory(dir)
}

// A hard link to this exact pending record identifies disposable work during
// construction. Remove and sync it before exchange: the retained original
// must never be mistaken for an incomplete build.
func (r *receivedRecord) prepareRollbackStage(dir, spare string, image *baselineWALImage) error {
	marker := spare + ".building"
	absent, err := pathAbsent(spare)
	if err != nil {
		return err
	}
	building, err := claimRollbackBuild(dir, spare, marker, absent)
	if err != nil {
		return err
	}
	if !building {
		return r.verifyRollbackStage(dir, spare, image)
	}
	if err := r.finishRollbackBuild(dir, spare, image, absent); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return errors.WithStack(err)
	}
	return baselineSyncDirectory(dir)
}

func claimRollbackBuild(dir, spare, marker string, absent bool) (bool, error) {
	pending := filepath.Join(dir, receivedPendingName)
	info, err := os.Lstat(marker)
	if err == nil {
		if err := verifySelectedPath(pending, info); err != nil {
			return false, err
		}
		if err := clearRollbackCreateTemp(dir, spare, absent); err != nil {
			return false, err
		}
		return true, baselineSyncDirectory(dir)
	}
	if !os.IsNotExist(err) {
		return false, errors.WithStack(err)
	}
	if err := requireReceivedPathsAbsent(spare + ".tmp"); err != nil {
		return false, err
	}
	if !absent {
		return false, nil // completed stage; only validation is permitted
	}
	if err := os.Link(pending, marker); err != nil {
		return false, errors.WithStack(err)
	}
	return true, baselineSyncDirectory(dir)
}

func clearRollbackCreateTemp(dir, spare string, stageAbsent bool) error {
	temp := spare + ".tmp"
	if !stageAbsent {
		return requireReceivedPathsAbsent(temp)
	}
	err := syscall.Rmdir(temp)
	if err == nil || os.IsNotExist(err) {
		return nil
	}
	if !errors.Is(err, syscall.ENOTEMPTY) {
		return errors.WithStack(err)
	}
	return quarantineRollbackCreateTemp(dir, temp)
}

const nativeFirstSegment = "0000000000000000-0000000000000000.wal"

func quarantineRollbackCreateTemp(dir, temp string) error {
	if err := baselineRegularDirectory(temp); err != nil {
		return err
	}
	entries, err := os.ReadDir(temp)
	if err != nil {
		return errors.WithStack(err)
	}
	// Before native rename, Create can only have created its first segment.
	// Its data may still be incomplete.
	if len(entries) != 1 || entries[0].Name() != nativeFirstSegment || !entries[0].Type().IsRegular() {
		return errors.New("unexpected rollback create inventory")
	}
	info, err := entries[0].Info()
	if err != nil {
		return errors.WithStack(err)
	}
	if err := namespacePreallocationUnlinked(info); err != nil {
		return err
	}
	path := filepath.Join(temp, info.Name())
	if err := verifyRollbackCreatePrefix(dir, path); err != nil {
		return err
	}
	return retainRollbackCreateTemp(temp, path, info)
}

func retainRollbackCreateTemp(temp, path string, info os.FileInfo) error {
	if err := baselineSyncFile(path); err != nil {
		return err
	}
	if err := baselineSyncDirectory(temp); err != nil {
		return err
	}
	// Distinct interrupted attempts can coexist. Never replace an occupied name.
	id, err := reclaimID(info)
	if err != nil {
		return err
	}
	target := fmt.Sprintf("%s.interrupted-%d", temp, id.Inode)
	return renameDirNoReplace(temp, target)
}

// Native Create writes the genesis CRC, metadata, and empty snapshot in order
// over zero-filled preallocation. Accept any prefix of that exact byte stream.
func verifyRollbackCreatePrefix(dir, path string) error {
	r, err := pendingReceivedRecord(dir)
	if err != nil || r == nil {
		return errors.Join(err, errors.New("missing rollback create owner"))
	}
	snapshot, err := proto.Marshal(&walpb.Snapshot{Index: proto.Uint64(0), Term: proto.Uint64(0)})
	if err != nil {
		return errors.WithStack(err)
	}
	var expected []byte
	var crc uint32
	for _, record := range []*walpb.Record{
		{Type: proto.Int64(wal.CrcType)}, {Type: proto.Int64(wal.MetadataType), Data: r.Metadata},
		{Type: proto.Int64(wal.SnapshotType), Data: snapshot},
	} {
		crc = crc32.Update(crc, crc32cTable, record.Data)
		record.Crc = proto.Uint32(crc)
		frame, err := proto.Marshal(record)
		if err != nil {
			return errors.WithStack(err)
		}
		var length [walFrameWord]byte
		binary.LittleEndian.PutUint64(length[:], uint64(len(frame)))
		padding := (-len(frame)) & (walFrameWord - 1)
		if padding != 0 {
			length[walFrameWord-1] = walFramePaddingFlag | byte(padding)
		}
		expected = append(expected, length[:]...)
		expected = append(expected, frame...)
		expected = append(expected, make([]byte, padding)...)
	}
	return verifyZeroPaddedPrefix(path, expected)
}

func verifyZeroPaddedPrefix(path string, expected []byte) error {
	f, err := openBaselineEntry(path, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	got := make([]byte, len(expected))
	n, err := io.ReadFull(f, got)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return errors.WithStack(err)
	}
	prefix := bytes.TrimRight(got[:n], "\x00")
	if !bytes.Equal(prefix, expected[:len(prefix)]) {
		return errors.New("foreign rollback create segment")
	}
	return baselineZeroTail(f, int64(n))
}

var errIncompleteRollback = errors.New("incomplete predecessor WAL copy")

func (r *receivedRecord) finishRollbackBuild(dir, spare string, image *baselineWALImage, absent bool) error {
	if !absent {
		err := r.verifyRollbackStage(dir, spare, image)
		// An interrupted RemoveAll can leave any subset of the owned segments.
		if !errors.Is(err, errIncompleteRollback) && !errors.Is(err, errTornWALTail) && !errors.Is(err, errNoRuntimeWALRecords) && !errors.Is(err, errRuntimeWALSegmentGap) {
			return err // includes a fully copied stage from the interrupted attempt
		}
		// Only the pending-owned work directory can reach this branch.
		if err := os.RemoveAll(spare); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := r.copyPredecessor(spare, image); err != nil {
		return err
	}
	return r.verifyRollbackStage(dir, spare, image)
}

func (r *receivedRecord) verifyRollbackStage(dir, spare string, image *baselineWALImage) error {
	// A stage is created and populated, never repaired. Check the entire
	// inventory even if segment scanning would first encounter a gap.
	inventory, inventoryErr := inspectNamespaceWAL(spare)
	for _, file := range inventory.files {
		if strings.HasSuffix(file.name, ".broken") {
			return errors.Wrap(ErrOfflineBaseline, "repair backup in rollback stage")
		}
	}
	if inventoryErr != nil {
		return inventoryErr
	}
	replacement, err := readRuntimeNamespaceWAL(spare)
	if err != nil {
		return err
	}
	expected := *image
	expected.snapshots = image.snapshots[:len(image.snapshots)-1]
	if !bytes.Equal(replacement.metadata, image.metadata) {
		return errors.Wrap(ErrWALIdentity, "rollback stage metadata differs")
	}
	if !expected.equivalent(replacement) {
		return errIncompleteRollback
	}
	if err := r.checkPredecessorDescriptor(dir, replacement, "replacement predecessor cut differs"); err != nil {
		return err
	}
	// A retry may observe a complete copy before the previous process
	// finished syncing it. Stabilize its contents before exchanging names.
	for _, path := range replacement.segmentPaths {
		if err := baselineSyncFile(path); err != nil {
			return err
		}
	}
	return baselineSyncDirectory(spare)
}

func (r *receivedRecord) copyPredecessor(spare string, image *baselineWALImage) (err error) {
	w, err := wal.Create(zap.NewNop(), spare, image.metadata)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	stream := newBaselineWALImage()
	stream.recordSink = func(record *walpb.Record) error {
		if record.GetType() == wal.SnapshotType {
			s := stream.snapshots[len(stream.snapshots)-1]
			if s.GetIndex() == r.After.Index || s.GetIndex() == 0 {
				return nil
			}
		}
		return writeBaselineRecord(w, record)
	}
	var crc uint32
	for _, path := range image.segmentPaths {
		crc, err = readBaselineSegment(path, stream, crc)
		if err != nil {
			return err
		}
	}
	return errors.WithStack(w.Sync())
}
