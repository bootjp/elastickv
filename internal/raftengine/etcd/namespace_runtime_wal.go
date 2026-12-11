package etcd

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// A native writer must ReadAll before appending. When that read would
// accumulate shadowed entries, exchange in a WAL of the effective entries.
// Retain the original physical sequence as the pending record's witness
// across the exchange, including a crash before pending retirement.
type pendingPredecessorReplay struct {
	source     *baselineWALImage
	inventory  namespaceWALInventory
	entries    []pendingReplayEntry
	snapshots  []*walpb.Snapshot
	exchanged  bool
	compactSHA []byte
}

type pendingReplayEntry struct {
	index    uint64
	ordinal  int64
	identity [sha256.Size]byte
}

func predecessorReplayPlan(w *receivedWALInspection, r *receivedRecord) (*pendingPredecessorReplay, error) {
	p := &pendingPredecessorReplay{source: &w.header, inventory: w.inventory}
	err := w.visitRows(func(n int64, row receivedWALRow) error {
		if row.Type == wal.EntryType {
			p.retainOrdinal(n, row, w.lastEntryIndex)
			return nil
		}
		s, err := w.snapshotRecord(row)
		if err == nil {
			p.source.snapshots = append(p.source.snapshots, s)
			if !nativeCreateSnapshot(n, s) {
				p.snapshots = append(p.snapshots, s)
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if int64(len(p.entries)) != w.spool.depth {
		return nil, errors.New("received predecessor journal differs from validated history")
	}
	return p, p.selectSnapshots(r)
}

func (p *pendingPredecessorReplay) retainOrdinal(n int64, row receivedWALRow, last uint64) {
	// The final physical entry truncates every index above it.
	if row.Index > last {
		return
	}
	for len(p.entries) > 0 && p.entries[len(p.entries)-1].index >= row.Index {
		p.entries = p.entries[:len(p.entries)-1]
	}
	p.entries = append(p.entries, pendingReplayEntry{row.Index, n, row.Identity})
}

func (p *pendingPredecessorReplay) selectSnapshots(r *receivedRecord) error {
	for i, s := range p.snapshots {
		if s.GetIndex() <= r.BeforeCommit {
			continue
		}
		if r.Replace || i != len(p.snapshots)-1 || s.GetIndex() != r.After.Index || s.GetTerm() != r.After.Term {
			return errors.New("unowned snapshot record in received predecessor")
		}
		if _, err := r.selectedRoster(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{ConfState: s.ConfState}}); err != nil {
			return err
		}
		p.snapshots = p.snapshots[:i]
	}
	return nil
}

func (p *pendingPredecessorReplay) verify(w *receivedWALInspection) error {
	if !bytes.Equal(w.header.metadata, p.source.metadata) || !proto.Equal(w.header.hardState, p.source.hardState) || !proto.Equal(w.header.genesis, p.source.genesis) ||
		w.header.entryCount != uint64(len(p.entries)) {
		return errors.New("compact predecessor header or entry count differs")
	}
	remaining := *p
	if err := w.visitRows(func(n int64, row receivedWALRow) error { return remaining.matchRow(w, n, row) }); err != nil {
		return err
	}
	if len(remaining.snapshots) != 0 || len(remaining.entries) != 0 {
		return errors.New("incomplete compact predecessor")
	}
	p.compactSHA = w.header.entrySequence.Sum(nil)
	return nil
}

func (p *pendingPredecessorReplay) matchRow(w *receivedWALInspection, n int64, row receivedWALRow) error {
	if row.Type == wal.EntryType {
		if len(p.entries) == 0 || p.entries[0].identity != row.Identity {
			return errors.New("compact predecessor entry differs")
		}
		p.entries = p.entries[1:]
		return nil
	}
	s, err := w.snapshotRecord(row)
	if err != nil {
		return err
	}
	if nativeCreateSnapshot(n, s) {
		return nil // wal.Create's empty snapshot
	}
	if len(p.snapshots) == 0 || !proto.Equal(s, p.snapshots[0]) {
		return errors.New("compact predecessor snapshot differs")
	}
	p.snapshots = p.snapshots[1:]
	return nil
}

func nativeCreateSnapshot(ordinal int64, s *walpb.Snapshot) bool {
	return ordinal == 0 && proto.Equal(s, &walpb.Snapshot{Index: proto.Uint64(0), Term: proto.Uint64(0)})
}

func (p *pendingPredecessorReplay) install(dir string, r *receivedRecord) error {
	stage := r.rollbackStage(dir) + ".compact"
	if p.exchanged {
		return errors.Join(baselineSyncDirectory(stage), baselineSyncDirectory(dir))
	}
	absent, err := pathAbsent(stage)
	if err != nil {
		return err
	}
	if absent {
		if err := p.build(dir, stage, r); err != nil {
			return err
		}
	}
	spare, err := r.ownedCompactWAL(dir)
	if err != nil {
		return err
	}
	return p.exchange(dir, spare, r)
}

func (p *pendingPredecessorReplay) exchange(dir, spare string, r *receivedRecord) error {
	copyWAL, err := inspectReceivedWAL(dir, spare, r.After.Index, false)
	if err != nil {
		return err
	}
	defer copyWAL.spool.close()
	if err := p.verify(copyWAL); err != nil {
		return err
	}
	if err := checkReceivedInventory(filepath.Join(dir, walDirName), p.inventory); err != nil {
		return err
	}
	segments := slices.Concat(p.source.segmentPaths, copyWAL.header.segmentPaths)
	if err := syncReceivedSelection(dir, segments); err != nil {
		return err
	}
	if err := errors.Join(baselineSyncDirectory(spare), baselineSyncDirectory(dir)); err != nil {
		return err
	}
	if err := baselineAtomicExchange(filepath.Join(dir, walDirName), spare); err != nil {
		return err
	}
	if err := baselineSyncDirectory(filepath.Dir(spare)); err != nil {
		return err
	}
	return baselineSyncDirectory(dir)
}

func (r *receivedRecord) ownedCompactWAL(dir string) (string, error) {
	stage := r.rollbackStage(dir) + ".compact"
	if err := baselineRegularDirectory(stage); err != nil {
		return "", err
	}
	owner, err := baselineLstat(filepath.Join(dir, receivedPendingName))
	if err != nil {
		return "", err
	}
	if err := verifySelectedPath(filepath.Join(stage, receivedPendingName), owner); err != nil {
		return "", err
	}
	return filepath.Join(stage, walDirName), nil
}

const predecessorTempPrefix = ".received-predecessor-"

// A linked pending marker identifies a finished build even if its rename
// was lost. Adopt that build under the root lock. exchange verifies the WAL
// against the original replay plan before it can become selected.
func linkedPredecessorBuild(dir string) (string, error) {
	owner, err := baselineLstat(filepath.Join(dir, receivedPendingName))
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", errors.WithStack(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), predecessorTempPrefix) {
			continue
		}
		tmp := filepath.Join(dir, entry.Name())
		marker, err := baselineLstat(filepath.Join(tmp, receivedPendingName))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		if os.SameFile(owner, marker) {
			return tmp, nil
		}
	}
	return "", nil
}

func (p *pendingPredecessorReplay) build(dir, spare string, r *receivedRecord) error {
	tmp, err := linkedPredecessorBuild(dir)
	if err != nil {
		return err
	}
	if tmp != "" {
		if err := baselineSyncDirectory(tmp); err != nil {
			return err
		}
		return renameDirNoReplace(tmp, spare)
	}
	tmp, err = os.MkdirTemp(dir, predecessorTempPrefix+"*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, walDirName)
	writer, err := wal.Create(zap.NewNop(), path, p.source.metadata)
	if err != nil {
		return errors.WithStack(err)
	}
	err = p.copyRecords(writer, r)
	if err = errors.Join(err, writer.Close()); err != nil {
		return err
	}
	if err := baselineSyncDirectory(path); err != nil {
		return err
	}
	if err := os.Link(filepath.Join(dir, receivedPendingName), filepath.Join(tmp, receivedPendingName)); err != nil {
		return errors.WithStack(err)
	}
	if err := baselineSyncDirectory(tmp); err != nil {
		return err
	}
	return renameDirNoReplace(tmp, spare)
}

func (p *pendingPredecessorReplay) copyRecords(writer *wal.WAL, r *receivedRecord) error {
	var ordinal int64
	var next int
	consume := func(rec *walpb.Record) error {
		switch rec.GetType() {
		case wal.EntryType:
			ordinal++
			if next == len(p.entries) || ordinal-1 != p.entries[next].ordinal {
				return nil
			}
			next++
		case wal.SnapshotType:
			ordinal++
			var s walpb.Snapshot
			if err := proto.Unmarshal(rec.Data, &s); err != nil {
				return errors.WithStack(err)
			}
			if nativeCreateSnapshot(ordinal-1, &s) || s.GetIndex() == r.After.Index {
				return nil
			}
		}
		return writeBaselineRecord(writer, rec)
	}
	var crc uint32
	for _, path := range p.source.segmentPaths {
		var err error
		crc, err = scanPendingSegment(path, crc, consume)
		if err != nil {
			return err
		}
	}
	return errors.WithStack(writer.Sync())
}

type namespaceWALFile struct {
	name string
	info os.FileInfo
}

type namespaceWALInventory struct {
	directory    os.FileInfo
	files        []namespaceWALFile
	segments     []string
	lastSequence uint64
	segmentGap   bool
}

var errRuntimeWALSegmentGap = errors.Wrap(ErrOfflineBaseline, "runtime WAL segment gap")
var errNoRuntimeWALRecords = errors.Wrap(ErrOfflineBaseline, "runtime WAL directory has no records")

// Runtime recovery recognizes etcd's preallocations and torn-tail backups.
// Offline observation/preparation still uses the stricter baselineWALNames.
func inspectNamespaceWAL(dir string) (namespaceWALInventory, error) {
	var inventory namespaceWALInventory
	root, err := openOwnedRaftDirectory(dir)
	if err != nil {
		return inventory, err
	}
	defer root.Close()
	inventory.directory, err = root.Stat(".")
	if err != nil {
		return inventory, errors.WithStack(err)
	}
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return inventory, errors.WithStack(err)
	}
	for _, entry := range entries {
		if err := inventory.add(root, entry.Name()); err != nil {
			return inventory, err
		}
	}
	// Inspect every name before classifying a gap as interrupted stage cleanup.
	if inventory.segmentGap {
		return inventory, errRuntimeWALSegmentGap
	}
	if len(inventory.segments) == 0 {
		for _, file := range inventory.files {
			if !isWALAllocatorFile(file.name) {
				return inventory, errors.Wrap(ErrOfflineBaseline, "runtime WAL has backups but no segments")
			}
		}
		return inventory, errNoRuntimeWALRecords
	}
	return inventory, nil
}

func isWALAllocatorFile(name string) bool {
	return name == "0.tmp" || name == "1.tmp"
}

func (i *namespaceWALInventory) add(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		return errors.Wrap(ErrOfflineBaseline, "non-regular runtime WAL file")
	}
	segment, backup := strings.CutSuffix(name, ".broken")
	if backup {
		if _, err := namespaceWALSequence(segment); err != nil {
			return err
		}
	}
	if isWALAllocatorFile(name) || backup {
		// The allocator can reuse a temp and Repair can truncate its backup.
		// Neither may alias a retained file. Neither contains active records.
		if err := namespacePreallocationUnlinked(info); err != nil {
			return err
		}
	} else if err := i.addSegment(name); err != nil {
		return err
	}
	i.files = append(i.files, namespaceWALFile{name: name, info: info})
	return nil
}

func namespaceWALSequence(name string) (uint64, error) {
	var sequence, index uint64
	if _, err := fmt.Sscanf(name, "%016x-%016x.wal", &sequence, &index); err != nil || name != fmt.Sprintf("%016x-%016x.wal", sequence, index) {
		return 0, errors.Wrap(ErrOfflineBaseline, "unknown runtime WAL directory entry")
	}
	return sequence, nil
}

func (i *namespaceWALInventory) addSegment(name string) error {
	sequence, err := namespaceWALSequence(name)
	if err != nil {
		return err
	}
	if len(i.segments) != 0 {
		if sequence <= i.lastSequence {
			return errors.Wrap(ErrOfflineBaseline, "non-increasing runtime WAL segment sequence")
		}
		if sequence-i.lastSequence > 1 {
			i.segmentGap = true
		}
	}
	i.lastSequence = sequence
	i.segments = append(i.segments, name)
	return nil
}

func readRuntimeNamespaceWAL(dir string) (*baselineWALImage, error) {
	// Both the canonical namespace and a rollback stage live immediately
	// beneath the group root. A pending record still owns either read.
	ordinary, err := pathAbsent(filepath.Join(filepath.Dir(dir), receivedPendingName))
	if err != nil {
		return nil, err
	}
	image := newBaselineWALImage()
	image.keepPayloads = ordinary
	if err := readRuntimeWALInto(dir, image); err != nil {
		return nil, err
	}
	return image, nil
}

// On a torn tail, image contains only the successfully decoded prefix.
// Recovery uses it to check the selected payload before allowing WAL repair.
func readRuntimeWALInto(dir string, image *baselineWALImage) error {
	scan := scanWALSegment
	if !image.keepPayloads {
		scan = scanPendingSegment
	}
	scanErr := scanRuntimeSegments(dir, image, scan)
	if scanErr != nil && !errors.Is(scanErr, errTornWALTail) {
		return scanErr
	}
	cut := latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit())
	var suffix map[uint64]*raftpb.Entry
	if !image.keepPayloads {
		suffix = image.entries
	}
	_, err := image.validateRuntimeReplay(dir, cut, suffix)
	if err != nil {
		return err
	}
	return scanErr
}

func scanRuntimeWAL(dir string, image *baselineWALImage) error {
	return scanRuntimeSegments(dir, image, scanWALSegment)
}

func scanPendingSegment(path string, crc uint32, consume func(*walpb.Record) error) (uint32, error) {
	info, err := baselineLstat(path)
	if err != nil {
		return 0, err
	}
	return scanReceivedSegment(path, info, crc, consume)
}

func scanRuntimeSegments(dir string, image *baselineWALImage, scan func(string, uint32, func(*walpb.Record) error) (uint32, error)) error {
	inventory, err := inspectNamespaceWAL(dir)
	if err != nil {
		return err
	}
	image.genesisAllowed = inventory.segments[0] == "0000000000000000-0000000000000000.wal"
	var crc uint32
	for i, name := range inventory.segments {
		path := filepath.Join(dir, name)
		image.segmentPaths = append(image.segmentPaths, path)
		crc, err = scan(path, crc, image.consume)
		if errors.Is(err, errTornWALTail) && i != len(inventory.segments)-1 {
			return errors.Wrapf(ErrOfflineBaseline, "torn nonfinal WAL segment %s", name)
		}
		if err != nil {
			return errors.Wrapf(err, "read runtime WAL %s", name)
		}
	}
	if !image.metadataSeen {
		return errors.Wrap(ErrOfflineBaseline, "missing runtime WAL metadata record")
	}
	// This is selected namespace replay input, NOT an offline file fingerprint.
	// No preallocation bytes are interpreted as records or baseline equality.
	return nil
}

// etcd stores the unpadded record size in the low seven bytes.
const (
	walFrameWord        = 8
	walFrameLengthBits  = 56
	walFramePaddingFlag = 0x80
	maxWALFrameSize     = 1<<walFrameLengthBits - 1
)

func checkTornRecordExtent(f *os.File, offset int64) error {
	if offset == 0 {
		return errors.Wrap(ErrOfflineBaseline, "torn initial WAL frame")
	}
	var prefix [walFrameWord + walRecordPrefixBytes]byte
	n, err := f.ReadAt(prefix[:], offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return errors.WithStack(err)
	}
	if n < walFrameWord {
		return errTornWALTail // physical EOF inside the length word
	}
	length, pad, valid := walFrameLength(prefix[:])
	if !valid {
		return errors.Wrap(ErrOfflineBaseline, "invalid WAL frame length or padding")
	}
	bodyStart := offset + walFrameWord
	body := prefix[walFrameWord:n]
	return checkTornWALBody(f, bodyStart, body, length, pad, errors.Is(err, io.EOF))
}

func checkTornWALBody(f *os.File, bodyStart int64, body []byte, length, pad int64, physicalEOF bool) error {
	// A sector or physical EOF may split the protobuf prefix itself. Parse
	// only the bytes preceding the boundary: preallocation is not a varint.
	cut := (-bodyStart) & (walSectorSize - 1)
	if len(bytes.TrimRight(body, "\x00")) == 0 {
		cut = 0 // The length word can be the last completed write.
	}
	if cut < int64(len(body)) && incompleteWALPrefix(body[:cut], length) && len(bytes.TrimRight(body[cut:], "\x00")) == 0 {
		if err := baselineZeroTail(f, bodyStart+cut); err != nil {
			return err
		}
		return errTornWALTail
	}
	if physicalEOF && incompleteWALPrefix(body, length) {
		return errTornWALTail
	}
	size, err := walRecordSizeFromPrefix(body)
	if err != nil || size != length {
		return errors.Wrap(ErrOfflineBaseline, "WAL frame and record lengths disagree")
	}
	return verifyTornWALBody(f, bodyStart, length, pad)
}

const (
	walSectorSize        = 512 // Minimum sector size used by etcd's torn-write detector.
	walRecordPrefixBytes = 3 * (1 + binary.MaxVarintLen64)
	walRecordTypeTag     = 0x08
	walRecordCRCTag      = 0x10
	walRecordDataTag     = 0x1a
	walCRCValueOffset    = 3 // type tag, type value, CRC tag
)

func walFrameLength(word []byte) (length, pad int64, valid bool) {
	frame := binary.LittleEndian.Uint64(word)
	length = int64(frame & maxWALFrameSize)
	pad = -length & (walFrameWord - 1)
	var flags byte
	if pad != 0 {
		flags = walFramePaddingFlag | byte(pad)
	}
	return length, pad, length != 0 && word[walFrameWord-1] == flags
}

// The native decoder checksums Data alone. Verify the complete framing prefix
// and its unpadded extent before trusting the offset it advances to. Bytes
// inside Data (including unknown Raft protobuf fields) remain opaque here.
func checkDecodedWALExtent(f *os.File, start, end int64, record *walpb.Record) error {
	var expected [walRecordPrefixBytes]byte
	kind := record.GetType()
	if kind < wal.MetadataType || kind > wal.SnapshotType {
		return errors.Wrap(ErrOfflineBaseline, "unknown WAL record type")
	}
	prefix := append(expected[:0], walRecordTypeTag, byte(kind), walRecordCRCTag)
	prefix = protowire.AppendVarint(prefix, uint64(record.GetCrc()))
	if record.Data != nil {
		prefix = append(prefix, walRecordDataTag)
		prefix = protowire.AppendVarint(prefix, uint64(len(record.Data)))
	}
	var header [walFrameWord + walRecordPrefixBytes]byte
	n, err := f.ReadAt(header[:walFrameWord+len(prefix)], start)
	if err != nil {
		return errors.Wrap(err, "read decoded WAL frame prefix")
	}
	length, pad, valid := walFrameLength(header[:])
	if !valid || length != int64(len(prefix))+int64(len(record.Data)) || end-start != walFrameWord+length+pad || !bytes.Equal(header[walFrameWord:n], prefix) {
		return errors.Wrap(ErrOfflineBaseline, "noncanonical WAL record envelope")
	}
	return nil
}

func incompleteWALPrefix(body []byte, length int64) bool {
	_, err := walRecordSizeFromPrefix(body)
	return int64(len(body)) < length && len(body) < 3*walFrameWord && errors.Is(err, io.ErrUnexpectedEOF)
}

func verifyTornWALBody(f *os.File, start, length, pad int64) error {
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	end := start + length + pad
	writtenEnd := info.Size()
	if end <= writtenEnd {
		// An isolated zero sector inside a corrupt payload is not a torn tail.
		// The unwritten final sector must continue as zeros to the physical EOF.
		writtenEnd = max(start, (start+length-1)&^(walSectorSize-1))
		if err := baselineZeroTail(f, writtenEnd); err != nil {
			return err
		}
	}
	return rejectEmbeddedWALFrames(f, start+walFrameWord, writtenEnd)
}

func rejectEmbeddedWALFrames(f *os.File, offset, end int64) error {
	// The frame and protobuf lengths share a sector. Even when they agree,
	// neither proves that the region to discard contains just one record.
	// Inspect every possible subsequent aligned header in the written bytes.
	r := bufio.NewReader(io.NewSectionReader(f, offset, max(0, end-offset)))
	for {
		prefix, err := r.Peek(walFrameWord + walRecordPrefixBytes)
		if err != nil && !errors.Is(err, io.EOF) {
			return errors.WithStack(err)
		}
		if len(prefix) < walFrameWord+walCRCValueOffset {
			return errTornWALTail
		}
		if plausibleWALFrame(prefix) {
			return errors.Wrap(ErrOfflineBaseline, "possible later record inside damaged WAL frame")
		}
		if _, err := r.Discard(walFrameWord); err != nil {
			return errors.WithStack(err)
		}
	}
}

// This is a veto on repair. An embedded record is never used to resume replay.
func plausibleWALFrame(prefix []byte) bool {
	length, _, valid := walFrameLength(prefix)
	body := prefix[walFrameWord:]
	if !valid {
		return false
	}
	// Both the CRC initializer and metadata belong to the segment header.
	// Neither can follow an entry in the same segment.
	if body[1] == byte(wal.CrcType) || body[1] == byte(wal.MetadataType) {
		return false
	}
	header, payload, err := walRecordExtent(body)
	if err != nil || header+payload != length {
		return false
	}
	if body[1] != byte(wal.StateType) || header+payload > int64(len(body)) {
		return true
	}
	// saveState never emits an empty state, including explicitly encoded zeros.
	var state raftpb.HardState
	return proto.Unmarshal(body[header:header+payload], &state) != nil || !etcdraft.IsEmptyHardState(&state)
}

// etcd marshals walpb.Record as type (1), CRC (2), then data (3).
// Read the data length without reading or allocating the entry payload.
func walRecordSizeFromPrefix(prefix []byte) (int64, error) {
	header, payload, err := walRecordExtent(prefix)
	return header + payload, err
}

func walRecordExtent(prefix []byte) (header, payload int64, err error) {
	var value uint64
	rest := prefix
	for _, field := range [...]struct {
		tag      byte
		min, max uint64
	}{
		{walRecordTypeTag, uint64(wal.MetadataType), uint64(wal.SnapshotType)},
		{walRecordCRCTag, 0, math.MaxUint32},
		{walRecordDataTag, 0, maxWALFrameSize},
	} {
		if len(rest) == 0 {
			return 0, 0, io.ErrUnexpectedEOF
		}
		if rest[0] != field.tag {
			return 0, 0, errors.Wrap(ErrOfflineBaseline, "invalid WAL record prefix")
		}
		var n int
		value, n = binary.Uvarint(rest[1:])
		if n == 0 && len(rest)-1 < protowire.SizeVarint(field.max) {
			return 0, 0, io.ErrUnexpectedEOF
		}
		if n != protowire.SizeVarint(value) || value < field.min || value > field.max {
			return 0, 0, errors.Wrap(ErrOfflineBaseline, "invalid WAL record varint")
		}
		rest = rest[1+n:]
	}
	return int64(len(prefix) - len(rest)), int64(value), nil
}

// Ordinary startup has no pending record to establish ownership of a snapshot
// above commit. Inspect the physical records before opening the writer.
func ordinaryWALSelection(dir string, identity *WALIdentity) (*walpb.Snapshot, bool, error) {
	record, _, torn, err := validatedOrdinaryWAL(dir, identity)
	return record, torn, err
}

func validatedOrdinaryWAL(dir string, identity *WALIdentity) (*walpb.Snapshot, *validatedWALReplay, bool, error) {
	image := newBaselineWALImage()
	err := scanRuntimeWAL(dir, image)
	torn := errors.Is(err, errTornWALTail)
	if err != nil && !torn {
		return nil, nil, false, err
	}
	if !image.metadataSeen {
		return nil, nil, false, errors.Wrap(ErrWALIdentity, "missing WAL metadata")
	}
	if err := verifyWALIdentity(image.metadata, identity); err != nil {
		return nil, nil, false, err
	}
	commit := image.hardState.GetCommit()
	for _, rec := range image.snapshots {
		if rec.GetIndex() > commit {
			return nil, nil, false, errors.Errorf("unowned WAL snapshot %d above commit %d", rec.GetIndex(), commit)
		}
	}
	record := latestCommittedSnapshot(image.snapshots, commit)
	replay, err := image.validateReplay(dir, record)
	return record, replay, torn, err
}

// The crash model assumes synced bytes remain intact. Bind the effective log
// at the selected cut to the native decoder before enabling any writer or
// tail repair. Indistinguishable but consistent legacy histories are valid.
type validatedWALReplay struct {
	metadata []byte
	state    *raftpb.HardState
	suffix   []raftbootstrap.Digest
}

func (w *baselineWALImage) validateReplay(dir string, cut *walpb.Snapshot) (*validatedWALReplay, error) {
	return w.validateRuntimeReplay(dir, cut, nil)
}

// The namespace verifier needs configuration history for its epoch proof.
// Ordinary command bodies are needed only in the selected replay suffix.
func (w *baselineWALImage) validateRuntimeReplay(dir string, cut *walpb.Snapshot, materialize map[uint64]*raftpb.Entry) (*validatedWALReplay, error) {
	if cut == nil {
		return nil, errors.Wrap(ErrOfflineBaseline, "missing committed WAL snapshot record")
	}
	replay := &validatedWALReplay{metadata: w.metadata, state: w.hardState}
	index, term := cut.GetIndex(), cut.GetTerm()
	for _, i := range w.entryIndexes {
		if i <= cut.GetIndex() {
			continue
		}
		entry := w.entries[i]
		if i != index+1 || entry.GetTerm() < term {
			return nil, errors.Wrapf(ErrOfflineBaseline, "discontinuous WAL suffix or regressing term at %d", i)
		}
		index, term = i, entry.GetTerm()
		replay.suffix = append(replay.suffix, w.physicalEntries[physicalEntrySlot{index: index, term: term}])
	}
	if commit := w.hardState.GetCommit(); commit < cut.GetIndex() || commit > index {
		return nil, errors.Wrapf(ErrOfflineBaseline, "snapshot %d and suffix through %d do not cover commit %d", cut.GetIndex(), index, commit)
	}
	if err := w.checkDisplacedCommitted(cut.GetIndex()); err != nil {
		return nil, err
	}
	if err := replay.checkReadOnly(dir, cut, materialize); err != nil {
		return nil, err
	}
	return replay, nil
}

func (w *baselineWALImage) checkDisplacedCommitted(snapshotIndex uint64) error {
	for i, prior := range w.displacedCommitted {
		if i > snapshotIndex && w.entries[i].GetTerm() != prior {
			return errors.Wrapf(ErrOfflineBaseline, "committed entry %d displaced", i)
		}
	}
	return nil
}

func (v *validatedWALReplay) checkReadOnly(dir string, cut *walpb.Snapshot, materialize map[uint64]*raftpb.Entry) error {
	reader, err := wal.OpenForRead(zap.NewNop(), dir, cut)
	if err != nil {
		return errors.WithStack(err)
	}
	metadata, state, entries, err := reader.ReadAll() // native read-only replay releases its segment readers at EOF
	if err != nil {
		return errors.WithStack(err)
	}
	if err := v.compare(metadata, state, entries); err != nil {
		return err
	}
	if materialize != nil {
		for _, entry := range entries {
			materialize[entry.GetIndex()] = entry
		}
	}
	return nil
}

func (v *validatedWALReplay) compare(metadata []byte, state *raftpb.HardState, entries []*raftpb.Entry) error {
	if !bytes.Equal(metadata, v.metadata) || !proto.Equal(state, v.state) || len(entries) != len(v.suffix) {
		return errors.Wrap(ErrOfflineBaseline, "native WAL replay differs from validated history")
	}
	for i, entry := range entries {
		kind, err := baselineEntryKind(entry)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(baselineEntryFrame(entry, kind, sha256.Sum256(entry.Data)))
		if digest != v.suffix[i] {
			return errors.Wrapf(ErrOfflineBaseline, "native WAL entry %d differs from validated history", entry.GetIndex())
		}
	}
	return nil
}
