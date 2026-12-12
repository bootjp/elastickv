package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const baselineCopyBufferBytes = 64 << 10
const genesisWALSegment = "0000000000000000-0000000000000000.wal"
const (
	baselineNormalKind byte = iota
	baselineConfKind
	baselineConfV2Kind
)

type physicalEntrySlot struct {
	index, term uint64
}

type baselineWALImage struct {
	displacedCommitted map[uint64]uint64 // First committed term displaced at each rewritten index.
	physicalEntries    map[physicalEntrySlot]raftbootstrap.Digest
	metadataSeen       bool
	metadata           []byte
	hardState          *raftpb.HardState
	entries            map[uint64]*raftpb.Entry
	entryDigests       map[uint64]raftbootstrap.Digest
	entryIndexes       []uint64 // Retained map keys in increasing order.
	entrySequence      hash.Hash
	segmentPaths       []string
	keepPayloads       bool
	inspectEntry       func(*raftpb.Entry) error
	recordSink         func(*walpb.Record) error
	genesisAllowed     bool
	genesis            *raftpb.ConfState
	entryCount         uint64
	snapshots          []*walpb.Snapshot
	fileDigest         raftbootstrap.Digest
	segmentWitness     hash.Hash
	lastSegment        string
	lastRecordEnd      int64
}

func (w *baselineWALImage) lastIndex() uint64 {
	var index uint64
	for i := range w.entries {
		index = max(index, i)
	}
	for _, snapshot := range w.snapshots {
		index = max(index, snapshot.GetIndex())
	}
	return index
}

func readBaselineWAL(dir string) (*baselineWALImage, error) {
	return readBaselineWALPayloads(dir, false)
}

func newBaselineWALImage() *baselineWALImage {
	return &baselineWALImage{
		physicalEntries:    make(map[physicalEntrySlot]raftbootstrap.Digest),
		displacedCommitted: make(map[uint64]uint64),
		hardState:          &raftpb.HardState{},
		entries:            make(map[uint64]*raftpb.Entry),
		entryDigests:       make(map[uint64]raftbootstrap.Digest),
		entrySequence:      sha256.New(),
	}
}

func readBaselineWALPayloads(dir string, keep bool) (*baselineWALImage, error) {
	return readBaselineWALInspected(dir, keep, nil)
}

func readBaselineWALInspected(dir string, keep bool, inspect func(*raftpb.Entry) error) (*baselineWALImage, error) {
	names, err := baselineWALNames(dir)
	if err != nil {
		return nil, err
	}
	image := newBaselineWALImage()
	image.keepPayloads = keep
	image.inspectEntry = inspect
	image.genesisAllowed = names[0] == genesisWALSegment
	var crc uint32
	for _, name := range names {
		path := filepath.Join(dir, name)
		image.segmentPaths = append(image.segmentPaths, path)
		crc, err = readBaselineSegment(path, image, crc)
		if err != nil {
			return nil, errors.Wrapf(err, "read offline WAL %s", name)
		}
	}
	if !image.metadataSeen {
		return nil, errors.Wrap(ErrOfflineBaseline, "missing WAL metadata record")
	}
	image.fileDigest, err = baselineTreeDigest(context.Background(), dir, "")
	if err != nil {
		return nil, err
	}
	return image, nil
}

func baselineWALNames(dir string) ([]string, error) {
	return scanWALSegmentNames(dir, false)
}

func scanWALSegmentNames(dir string, preallocating bool) ([]string, error) {
	if err := baselineRegularDirectory(dir); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var names []string
	var previous uint64
	for _, file := range files {
		name := file.Name()
		if preallocating && isWALScratchSegment(name) {
			continue // etcd's scratch segment has not joined the WAL.
		}
		seq, err := verifyWALSegmentName(dir, name)
		if err != nil {
			return nil, err
		}
		if len(names) != 0 && seq != previous+1 {
			return nil, errors.Wrap(ErrOfflineBaseline, "WAL segment gap")
		}
		previous = seq
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, errors.Wrap(ErrOfflineBaseline, "existing WAL required; no bootstrap")
	}
	return names, nil
}

func isWALScratchSegment(name string) bool {
	return name == "0.tmp" || name == "1.tmp"
}

func verifyWALSegmentName(dir, name string) (uint64, error) {
	var seq, index uint64
	if _, err := fmt.Sscanf(name, "%016x-%016x.wal", &seq, &index); err != nil || name != fmt.Sprintf("%016x-%016x.wal", seq, index) {
		return 0, errors.Wrap(ErrOfflineBaseline, "unknown WAL directory entry")
	}
	return seq, baselineRegularFile(filepath.Join(dir, name))
}

func readBaselineSegment(path string, image *baselineWALImage, priorCRC uint32) (uint32, error) {
	return readObservedBaselineSegment(path, image, priorCRC, nil, image.finishSegment)
}

func readObservedBaselineSegment(path string, image *baselineWALImage, priorCRC uint32,
	observe func(*walpb.Record, int64) error, finish func(*os.File, int64, bool) error,
) (uint32, error) {
	return scanObservedSegment(path, priorCRC, image.consume, observe, finish)
}

func scanWALSegment(path string, priorCRC uint32, consume func(*walpb.Record) error) (uint32, error) {
	return scanObservedSegment(path, priorCRC, consume, nil, finishBaselineSegment)
}

func scanObservedSegment(path string, priorCRC uint32, consume func(*walpb.Record) error,
	observe func(*walpb.Record, int64) error, finish func(*os.File, int64, bool) error,
) (uint32, error) {
	f, err := openBaselineEntry(path, 0)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	d := wal.NewDecoder(fileutil.NewFileReader(f))
	for ordinal := 0; ; ordinal++ {
		start := d.LastOffset()
		record := &walpb.Record{}
		err := d.Decode(record)
		if errors.Is(err, io.EOF) {
			return d.LastCRC(), finish(f, d.LastOffset(), ordinal == 0)
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, checkTornRecordExtent(f, d.LastOffset())
		}
		if err != nil {
			return 0, errors.WithStack(err)
		}
		if err := checkDecodedWALExtent(f, start, d.LastOffset(), record); err != nil {
			return 0, err
		}
		if err := consumeSegmentRecord(d, record, ordinal, priorCRC, consume); err != nil {
			return 0, err
		}
		if observe != nil {
			if err := observe(record, d.LastOffset()); err != nil {
				return 0, err
			}
		}
	}
}

func finishBaselineSegment(file *os.File, end int64, empty bool) error {
	if empty {
		return errors.Wrap(ErrOfflineBaseline, "empty WAL segment")
	}
	return baselineZeroTail(file, end)
}

func (w *baselineWALImage) finishSegment(file *os.File, end int64, empty bool) error {
	if err := finishBaselineSegment(file, end, empty); err != nil {
		return err
	}
	if w.segmentWitness == nil {
		return nil
	}
	w.lastSegment, w.lastRecordEnd = filepath.Base(file.Name()), end
	return hashSynchronizedWALSegment(w.segmentWitness, file, end)
}

var errTornWALTail = errors.Wrap(io.ErrUnexpectedEOF, "incomplete final WAL frame")

func consumeSegmentRecord(d wal.Decoder, record *walpb.Record, ordinal int, priorCRC uint32, consume func(*walpb.Record) error) error {
	if ordinal == 1 && record.GetType() != wal.MetadataType {
		return errors.Wrap(ErrWALIdentity, "missing segment metadata")
	}
	if ordinal == 0 && record.GetType() != wal.CrcType {
		return errors.Wrap(ErrOfflineBaseline, "missing segment CRC")
	}
	if record.GetType() != wal.CrcType {
		return consume(record)
	}
	crc := d.LastCRC()
	if crc == 0 {
		crc = priorCRC
	}
	if crc != 0 && record.GetCrc() != crc {
		return errors.Wrap(ErrOfflineBaseline, "WAL chain CRC mismatch")
	}
	d.UpdateCRC(record.GetCrc())
	return nil
}

func baselineZeroTail(f *os.File, offset int64) error {
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	r := io.NewSectionReader(f, offset, info.Size()-offset)
	buffer := make([]byte, baselineCopyBufferBytes)
	zero := make([]byte, len(buffer))
	for {
		n, err := r.Read(buffer)
		if !bytes.Equal(buffer[:n], zero[:n]) {
			return errors.Wrap(ErrOfflineBaseline, "nonzero data after WAL end")
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errors.WithStack(err)
		}
	}
}

func (w *baselineWALImage) consume(record *walpb.Record) error {
	if err := w.consumeValue(record); err != nil {
		return err
	}
	if w.recordSink != nil {
		return w.recordSink(record)
	}
	return nil
}

func (w *baselineWALImage) consumeValue(record *walpb.Record) error {
	switch record.GetType() {
	case wal.MetadataType:
		if w.metadataSeen && !bytes.Equal(w.metadata, record.Data) {
			return errors.Wrap(ErrOfflineBaseline, "conflicting WAL metadata")
		}
		w.metadata = bytes.Clone(record.Data)
		w.metadataSeen = true
	case wal.StateType:
		return w.consumeState(record.Data)
	case wal.EntryType:
		return w.consumeEntry(record.Data)
	case wal.SnapshotType:
		snapshot := &walpb.Snapshot{}
		if err := proto.Unmarshal(record.Data, snapshot); err != nil {
			return errors.WithStack(err)
		}
		w.observeGenesis(snapshot)
		w.snapshots = append(w.snapshots, snapshot)
	default:
		return errors.Wrap(ErrOfflineBaseline, "unknown WAL record")
	}
	return nil
}

func (w *baselineWALImage) observeGenesis(snapshot *walpb.Snapshot) {
	if !w.genesisBeforeState() {
		return
	}
	if snapshot.GetIndex() != 1 || snapshot.GetTerm() != 1 || snapshot.ConfState == nil {
		return
	}
	if len(w.snapshots) != 0 && w.snapshots[len(w.snapshots)-1].GetIndex() != 0 {
		return
	}
	w.genesis, _ = proto.Clone(snapshot.ConfState).(*raftpb.ConfState)
}

func (w *baselineWALImage) genesisBeforeState() bool {
	return w.genesisAllowed && w.entryCount == 0 && w.hardState.GetTerm() == 0 && w.hardState.GetCommit() == 0 && w.hardState.GetVote() == 0
}

func (w *baselineWALImage) consumeState(data []byte) error {
	state := &raftpb.HardState{}
	if err := proto.Unmarshal(data, state); err != nil {
		return errors.WithStack(err)
	}
	// Field 4 is Entry.Data. The legacy CRC alone cannot distinguish entry
	// and state envelopes. Check the wire evidence before accepting Commit.
	for fields := state.ProtoReflect().GetUnknown(); len(fields) > 0; {
		number, _, n := protowire.ConsumeField(fields)
		if n < 0 || number == 4 {
			return errors.Wrap(ErrOfflineBaseline, "invalid HardState extension or entry data")
		}
		fields = fields[n:]
	}
	if state.GetTerm() < w.hardState.GetTerm() || state.GetCommit() < w.hardState.GetCommit() {
		return errors.Wrap(ErrOfflineBaseline, "regressing HardState")
	}
	if state.GetTerm() == w.hardState.GetTerm() && w.hardState.GetVote() != 0 && state.GetVote() != w.hardState.GetVote() {
		return errors.Wrap(ErrOfflineBaseline, "conflicting vote in one term")
	}
	w.hardState = state
	return nil
}

func decodeBaselineEntry(data []byte) (*raftpb.Entry, byte, error) {
	entry := &raftpb.Entry{}
	if err := proto.Unmarshal(data, entry); err != nil {
		return nil, 0, errors.WithStack(err)
	}
	if entry.GetIndex() == 0 || entry.GetTerm() == 0 {
		return nil, 0, errors.Wrap(ErrOfflineBaseline, "invalid retained entry")
	}
	kind, err := baselineEntryKind(entry)
	return entry, kind, err
}

// Raft log matching applies to physical rewrites too, including slots
// dropped by a later suffix replacement.
func (w *baselineWALImage) consumeEntry(data []byte) error {
	entry, kind, err := decodeBaselineEntry(data)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(entry.Data)
	frame := baselineEntryFrame(entry, kind, digest)
	slot := physicalEntrySlot{index: entry.GetIndex(), term: entry.GetTerm()}
	identity := sha256.Sum256(frame)
	if prior, seen := w.physicalEntries[slot]; seen && prior != identity {
		return errors.Wrap(ErrOfflineBaseline, "conflicting WAL entries at the same index and term")
	}
	w.physicalEntries[slot] = identity
	w.entryCount++

	if err := w.inspectBaselineEntry(entry); err != nil {
		return err
	}
	if w.entrySequence != nil {
		_, _ = w.entrySequence.Write(frame)
	}
	w.retainEntry(entry, digest)
	return nil
}

func baselineEntryFrame(entry *raftpb.Entry, kind byte, digest raftbootstrap.Digest) []byte {
	frame := baselineAppendUint64(nil, entry.GetIndex())
	frame = baselineAppendUint64(frame, entry.GetTerm())
	frame = append(frame, kind)
	frame = append(frame, digest[:]...)
	unknown := entry.ProtoReflect().GetUnknown()
	frame = baselineAppendUint64(frame, uint64(len(unknown)))
	frame = append(frame, unknown...)
	return frame
}

func (w *baselineWALImage) retainEntry(entry *raftpb.Entry, digest raftbootstrap.Digest) {
	index := entry.GetIndex()
	for len(w.entryIndexes) > 0 {
		last := len(w.entryIndexes) - 1
		replaced := w.entryIndexes[last]
		if replaced < index {
			break
		}
		if replaced <= w.hardState.GetCommit() && w.displacedCommitted[replaced] == 0 {
			// Terms are nonzero. The physical slot map already binds this
			// (index, term) to its full entry identity across all reappends.
			w.displacedCommitted[replaced] = w.entries[replaced].GetTerm()
		}
		delete(w.entries, replaced)
		delete(w.entryDigests, replaced)
		w.entryIndexes = w.entryIndexes[:last]
	}
	w.entryIndexes = append(w.entryIndexes, index)
	if w.entryDigests != nil {
		w.entryDigests[index] = digest
	}
	if !w.keepPayloads && entry.GetType() == raftpb.EntryNormal {
		entry.Data = nil
	}
	w.entries[index] = entry
}

func (w *baselineWALImage) inspectBaselineEntry(entry *raftpb.Entry) error {
	if w.inspectEntry != nil {
		return w.inspectEntry(entry)
	}
	return nil
}

func baselineEntryKind(entry *raftpb.Entry) (byte, error) {
	switch entry.GetType() {
	case raftpb.EntryNormal:
		return baselineNormalKind, nil
	case raftpb.EntryConfChange:
		return baselineConfKind, nil
	case raftpb.EntryConfChangeV2:
		return baselineConfV2Kind, nil
	default:
		return 0, errors.Wrap(ErrOfflineBaseline, "unknown entry type")
	}
}

// Drop trailing separators so even a directory's final component is inspected
// without following it. Preserve the operator's parent directory spelling.
func baselineEntryParent(path string) (*os.Root, string, error) {
	trimmed := strings.TrimRight(path, string(filepath.Separator))
	dir, name := filepath.Split(trimmed)
	if trimmed == "" && path != "" {
		dir, name = path, "."
	} else if dir == "" {
		dir = "."
	}
	root, err := os.OpenRoot(dir)
	return root, name, errors.WithStack(err)
}

func baselineLstat(path string) (os.FileInfo, error) {
	root, name, err := baselineEntryParent(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	return info, errors.WithStack(err)
}

// Resolve both operations inside the same parent. Refuse special files before
// open and verify the inode before decoding or syncing the resulting handle.
func openBaselineEntry(path string, kind os.FileMode) (*os.File, error) {
	root, name, err := baselineEntryParent(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openBaselineRootEntry(root, name, kind)
}

func openBaselineRootEntry(root *os.Root, name string, kind os.FileMode) (*os.File, error) {
	expected, err := root.Lstat(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if expected.Mode().Type() != kind {
		return nil, errors.Wrap(ErrOfflineBaseline, "unexpected baseline file type")
	}
	// A FIFO swapped in after Lstat must not block recovery.
	return openVerifiedBaselineEntry(root, name, os.O_RDONLY, expected)
}

func openVerifiedBaselineEntry(root *os.Root, name string, flags int, expected os.FileInfo) (*os.File, error) {
	f, err := root.OpenFile(name, flags|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	info, err := f.Stat()
	if err == nil && !os.SameFile(expected, info) {
		err = errors.Wrap(ErrOfflineBaseline, "baseline file replaced during open")
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func baselineRegularFile(path string) error {
	info, err := baselineLstat(path)
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		return errors.Wrap(ErrOfflineBaseline, "non-regular source file")
	}
	return nil
}

func baselineRegularDirectory(path string) error {
	info, err := baselineLstat(path)
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.Wrap(ErrOfflineBaseline, "non-directory or symlink source")
	}
	return nil
}

// Length-framed relative names and contents bind the complete local source,
// including metadata and retained history, without trusting a selected row.
func baselineTreeDigest(ctx context.Context, root, skip string) (raftbootstrap.Digest, error) {
	var zero raftbootstrap.Digest
	dir, err := openOwnedRaftDirectory(root)
	if err != nil {
		return zero, err
	}
	defer dir.Close()
	h := sha256.New()
	if err := baselineHashDirectory(ctx, h, dir, "", skip); err != nil {
		return zero, errors.WithStack(err)
	}
	copy(zero[:], h.Sum(nil))
	return zero, nil
}

// Read entries in lexical order to preserve the baseline digest format.
func baselineHashDirectory(ctx context.Context, h io.Writer, dir *os.Root, prefix, skip string) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		name := entry.Name()
		rel := filepath.Join(prefix, name)
		switch {
		case entry.IsDir():
			err = baselineHashSubdirectory(ctx, h, dir, name, rel, skip)
		case entry.Type().IsRegular():
			err = baselineHashRootFile(h, dir, name, filepath.ToSlash(rel))
		default:
			return errors.Wrap(ErrOfflineBaseline, "non-regular source file")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func baselineHashSubdirectory(ctx context.Context, h io.Writer, parent *os.Root, name, rel, skip string) error {
	if rel == skip {
		return nil
	}
	child, err := openOwnedRaftChild(parent, name)
	if err != nil {
		return err
	}
	defer child.Close()
	return baselineHashDirectory(ctx, h, child, rel, skip)
}

func baselineHashTreeEntry(ctx context.Context, h io.Writer, root, skip, path string, entry os.DirEntry, walkErr error) error {
	if walkErr != nil {
		return errors.WithStack(walkErr)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return errors.WithStack(err)
	}
	if rel == "." {
		return nil
	}
	if rel == skip && entry.IsDir() {
		return filepath.SkipDir
	}
	if entry.Type()&os.ModeSymlink != 0 {
		return errors.Wrap(ErrOfflineBaseline, "symlink source")
	}
	if entry.IsDir() {
		return nil
	}
	return baselineHashFile(h, path, filepath.ToSlash(rel))
}

func baselineHashFile(w io.Writer, path, name string) error {
	root, entry, err := baselineEntryParent(path)
	if err != nil {
		return err
	}
	defer root.Close()
	return baselineHashRootFile(w, root, entry, name)
}

func baselineHashRootFile(w io.Writer, root *os.Root, entry, name string) error {
	f, err := openBaselineRootEntry(root, entry, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	size := info.Size()
	if size < 0 {
		return errors.Wrap(ErrOfflineBaseline, "invalid file size")
	}
	frame := baselineAppendUint64(nil, uint64(len(name)))
	frame = append(frame, name...)
	frame = baselineAppendUint64(frame, uint64(size))
	if _, err := w.Write(frame); err != nil {
		return errors.WithStack(err)
	}
	if _, err := io.Copy(w, f); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (w *baselineWALImage) equivalent(other *baselineWALImage) bool {
	if !proto.Equal(w.hardState, other.hardState) || len(w.entries) != len(other.entries) || !bytes.Equal(w.entrySequence.Sum(nil), other.entrySequence.Sum(nil)) {
		return false
	}
	for index, entry := range w.entries {
		if !proto.Equal(entry, other.entries[index]) || w.entryDigests[index] != other.entryDigests[index] {
			return false
		}
	}
	return slices.EqualFunc(baselineSnapshotRecords(w.snapshots), baselineSnapshotRecords(other.snapshots), func(a, b *walpb.Snapshot) bool { return proto.Equal(a, b) })
}

func baselineSnapshotRecords(records []*walpb.Snapshot) []*walpb.Snapshot {
	var result []*walpb.Snapshot
	for _, record := range records {
		if record.GetIndex() != 0 {
			result = append(result, record)
		}
	}
	return result
}
