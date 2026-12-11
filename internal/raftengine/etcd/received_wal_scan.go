package etcd

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The native encoder emits one-byte tags, a one-byte type and a running
// CRC32C varint. Its sibling chain may need all five CRC bytes.
func checkReceivedRewriteSize(size int) error {
	const prefix = 3 + 1 + binary.MaxVarintLen32
	if size > receivedMaxFrame || prefix+protowire.SizeBytes(size) > receivedMaxFrame {
		return errors.Wrap(errReceivedFrameBudget, "rewritten WAL record")
	}
	return nil
}

// Uses only the legacy metadata, HardState and digest helpers. All per-entry
// and per-snapshot history lives in scratch.
type receivedWALInspection struct {
	inventory               namespaceWALInventory
	lastEntryIndex          uint64
	entryBytes              uint64
	overwritten             bool
	suffixLength            uint64
	header                  baselineWALImage
	spool                   *receivedWALSpool
	cut                     *walpb.Snapshot
	candidate               uint64
	reconstruct, replace    bool
	lastState, lastMetadata int64
}

func inspectReceivedWAL(root, dir string, candidate uint64, reconstruct bool) (*receivedWALInspection, error) {
	w, torn, err := inspectReceivedWALPrefix(root, dir, candidate, reconstruct)
	if err == nil && torn {
		return nil, errors.Join(errTornWALTail, w.spool.close())
	}
	return w, err
}

// Only pending startup may use a verified torn prefix to authorize repair.
func inspectReceivedWALPrefix(root, dir string, candidate uint64, reconstruct bool) (*receivedWALInspection, bool, error) {
	inv, err := inspectNamespaceWAL(dir)
	if err != nil {
		return nil, false, err
	}
	s, err := newReceivedWALSpool(root)
	if err != nil {
		return nil, false, err
	}
	w := &receivedWALInspection{
		header: baselineWALImage{hardState: &raftpb.HardState{}, entrySequence: sha256.New()},
		spool:  s, candidate: candidate, reconstruct: reconstruct, lastState: -1, lastMetadata: -1,
	}
	scanErr := w.scan(dir, inv)
	w.header.snapshots = nil
	torn := errors.Is(scanErr, errTornWALTail)
	if scanErr != nil && !torn {
		return nil, false, errors.Join(scanErr, s.close())
	}
	if err := w.validate(root, inv.segments); err != nil {
		return nil, false, errors.Join(err, s.close())
	}
	if err := s.seal(); err != nil {
		return nil, false, errors.Join(err, s.close())
	}
	return w, torn, nil
}

func (w *receivedWALInspection) scan(dir string, inv namespaceWALInventory) error {
	w.inventory = inv
	w.header.genesisAllowed = inv.segments[0] == nativeFirstSegment
	var crc uint32
	var segment int64
	for _, file := range inv.files {
		if filepath.Ext(file.name) != walFileExt {
			continue
		}
		consume := func(rec *walpb.Record) error { return w.consume(segment, rec) }
		var err error
		path := filepath.Join(dir, file.name)
		w.header.segmentPaths = append(w.header.segmentPaths, path)
		crc, err = scanReceivedSegment(path, file.info, crc, consume)
		if err != nil {
			err = receivedSegmentError(dir, file.name, inv, err)
			return errors.Wrapf(err, "inspect received WAL %s", file.name)
		}
		segment++
	}
	if !w.header.metadataSeen {
		return errors.Wrap(ErrOfflineBaseline, "missing runtime WAL metadata record")
	}
	return checkReceivedInventory(dir, inv)
}

func receivedSegmentError(dir, name string, inv namespaceWALInventory, err error) error {
	if !errors.Is(err, errTornWALTail) {
		return err
	}
	if name != inv.segments[len(inv.segments)-1] {
		return errors.Wrap(ErrOfflineBaseline, "torn nonfinal WAL segment")
	}
	if pinErr := checkReceivedInventory(dir, inv); pinErr != nil {
		return pinErr
	}
	return err
}

func checkReceivedInventory(dir string, inv namespaceWALInventory) error {
	current, err := inspectNamespaceWAL(dir)
	if err != nil {
		return err
	}
	if !os.SameFile(inv.directory, current.directory) || !slices.Equal(inv.segments, current.segments) {
		return errors.New("received WAL directory or segments changed during inspection")
	}
	// Allocator temp names may change independently of the active log.
	for _, file := range inv.files {
		if filepath.Ext(file.name) == walFileExt {
			info, err := baselineLstat(filepath.Join(dir, file.name))
			if err != nil {
				return err
			}
			if err := checkReceivedFile(file.info, info); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkReceivedFile(expected, info os.FileInfo) error {
	if !os.SameFile(expected, info) || expected.Size() != info.Size() || !expected.ModTime().Equal(info.ModTime()) {
		return errors.New("received WAL segment changed during inspection")
	}
	return namespacePreallocationUnlinked(info)
}

// Feed the decoder exactly the header we checked. Peeking with ReadAt then
// letting the decoder reread a mutable header would race its allocation.
type receivedFrameReader struct {
	bytes.Reader
	info  os.FileInfo
	frame []byte
}

func (r *receivedFrameReader) FileInfo() (os.FileInfo, error) { return r.info, nil }

func (r *receivedFrameReader) next(src io.Reader, offset int64) (bool, error) {
	var word [walFrameWord]byte
	if offset == r.info.Size() {
		return false, nil
	}
	if _, err := io.ReadFull(src, word[:]); err != nil {
		return false, errors.WithStack(err)
	}
	if binary.LittleEndian.Uint64(word[:]) == 0 {
		return false, nil
	}
	length, pad, ok := walFrameLength(word[:])
	if !ok {
		return false, errors.New("invalid received WAL frame length or padding")
	}
	if length > receivedMaxFrame {
		return false, errors.Wrapf(errReceivedFrameBudget, "%d bytes (limit %d)", length, receivedMaxFrame)
	}
	size := walFrameWord + length + pad
	if size > r.info.Size()-offset {
		return false, errors.Wrap(io.ErrUnexpectedEOF, "incomplete received WAL frame")
	}
	r.frame = slices.Grow(r.frame[:0], int(size))[:size]
	copy(r.frame, word[:])
	if _, err := io.ReadFull(src, r.frame[walFrameWord:]); err != nil {
		return false, errors.WithStack(err)
	}
	r.Reset(r.frame)
	return true, nil
}

func scanReceivedSegment(path string, expected os.FileInfo, crc uint32, consume func(*walpb.Record) error) (uint32, error) {
	f, err := openBaselineEntry(path, 0)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if err := checkReceivedFile(expected, info); err != nil {
		return 0, err
	}
	return decodeReceivedSegment(f, info, crc, consume)
}

func decodeReceivedSegment(f *os.File, info os.FileInfo, crc uint32, consume func(*walpb.Record) error) (uint32, error) {
	r := &receivedFrameReader{info: info}
	d := wal.NewDecoder(r)
	src := bufio.NewReaderSize(io.NewSectionReader(f, 0, info.Size()), baselineCopyBufferBytes)
	for ordinal := 0; ; ordinal++ {
		start := d.LastOffset()
		ok, err := r.next(src, start)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, checkTornRecordExtent(f, start)
		}
		if err != nil {
			return 0, err
		}
		if !ok {
			if ordinal == 0 {
				return 0, errors.Wrap(ErrOfflineBaseline, "empty WAL segment")
			}
			return d.LastCRC(), baselineZeroTail(f, start)
		}
		var rec walpb.Record
		if err := d.Decode(&rec); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, checkTornRecordExtent(f, start)
			}
			return 0, errors.WithStack(err)
		}
		if err := checkDecodedWALExtent(f, start, d.LastOffset(), &rec); err != nil {
			return 0, err
		}
		if err := consumeSegmentRecord(d, &rec, ordinal, crc, consume); err != nil {
			return 0, err
		}
	}
}

func (w *receivedWALInspection) consume(segment int64, rec *walpb.Record) error {
	row := receivedWALRow{Segment: segment, Type: rec.GetType(), Commit: w.header.hardState.GetCommit()}
	switch rec.GetType() {
	case wal.MetadataType:
		w.lastMetadata = segment
		return w.header.consumeValue(rec)
	case wal.StateType:
		w.lastState = segment
		return w.header.consumeState(rec.Data)
	case wal.SnapshotType:
		s := &walpb.Snapshot{}
		if err := proto.Unmarshal(rec.Data, s); err != nil {
			return errors.WithStack(err)
		}
		row.Index, row.Term = s.GetIndex(), s.GetTerm()
		if w.header.genesisBeforeState() {
			w.header.observeGenesis(s)
			// Genesis recognition needs only the immediately preceding snapshot.
			w.header.snapshots = append(w.header.snapshots[:0], s)
		}
		w.replace = w.replace || row.Index >= w.candidate
		return w.spool.append(row, rec.Data)
	case wal.EntryType:
		return w.consumeEntry(row, rec.Data)
	default:
		return errors.Wrap(ErrOfflineBaseline, "unknown WAL record")
	}
}

func (w *receivedWALInspection) consumeEntry(row receivedWALRow, raw []byte) error {
	e, kind, err := decodeBaselineEntry(raw)
	if err != nil {
		return err
	}
	w.header.entryCount++
	row.Index, row.Term = e.GetIndex(), e.GetTerm()
	w.overwritten = w.overwritten || row.Index <= w.lastEntryIndex
	w.lastEntryIndex = row.Index
	w.entryBytes += uint64(len(raw))
	frame := baselineEntryFrame(e, kind, sha256.Sum256(e.Data))
	row.Identity = sha256.Sum256(frame)
	_, _ = w.header.entrySequence.Write(frame)
	w.replace = w.replace || row.Index > w.candidate
	if !w.reconstruct || row.Index > w.candidate {
		raw = nil
	}
	return w.spool.append(row, raw)
}

// Select in physical order. State may commit a snapshot long after it was
// written, including after a higher-index snapshot was appended.
func (w *receivedWALInspection) selectCut() error {
	for n := w.spool.rows - 1; n >= 0; n-- {
		row, err := readReceivedRow(w.spool.journal, n, nil)
		if err != nil {
			return err
		}
		if row.Type != wal.SnapshotType || row.Index > w.header.hardState.GetCommit() {
			continue
		}
		raw, err := w.spool.bytes(row)
		if err != nil {
			return err
		}
		w.cut = &walpb.Snapshot{}
		if err := proto.Unmarshal(raw, w.cut); err != nil {
			return errors.WithStack(err)
		}
		if w.reconstruct && w.replace {
			return w.checkSiblingHeader()
		}
		return nil
	}
	return errors.Wrap(ErrOfflineBaseline, "missing committed WAL snapshot record")
}

func (w *receivedWALInspection) visitRows(visit func(int64, receivedWALRow) error) error {
	h := sha256.New()
	for n := int64(0); n < w.spool.rows; n++ {
		row, err := readReceivedRow(w.spool.journal, n, h)
		if err != nil {
			return err
		}
		if err := visit(n, row); err != nil {
			return err
		}
	}
	if !bytes.Equal(h.Sum(nil), w.spool.journalHash.Sum(nil)) {
		return errors.New("received WAL scratch journal checksum mismatch")
	}
	return nil
}

func (w *receivedWALInspection) siblingSnapshot() *walpb.Snapshot {
	return &walpb.Snapshot{Index: proto.Uint64(w.cut.GetIndex()), Term: proto.Uint64(w.cut.GetTerm()), ConfState: w.cut.ConfState}
}

func (w *receivedWALInspection) snapshotRecord(row receivedWALRow) (*walpb.Snapshot, error) {
	raw, err := w.spool.bytes(row)
	if err != nil {
		return nil, err
	}
	var s walpb.Snapshot
	if err := proto.Unmarshal(raw, &s); err != nil {
		return nil, errors.WithStack(err)
	}
	return &s, nil
}

func (w *receivedWALInspection) checkSiblingHeader() error {
	for _, size := range []int{len(w.header.metadata), proto.Size(w.siblingSnapshot()), proto.Size(w.header.hardState)} {
		if err := checkReceivedRewriteSize(size); err != nil {
			return err
		}
	}
	return nil
}

// etcd Open starts at the last segment whose filename index is <= cut.
func receivedStartSegment(segments []string, cut uint64) (int64, error) {
	for i := len(segments) - 1; i >= 0; i-- {
		name := segments[i]
		index, err := strconv.ParseUint(name[17:len(name)-len(walFileExt)], 16, 64)
		if err != nil {
			return 0, errors.WithStack(err)
		}
		if index <= cut {
			return int64(i), nil
		}
	}
	return 0, errors.WithStack(wal.ErrFileNotFound)
}

// Check even snapshots in segments the native reader would skip. Equal
// index and term alone do not establish the selected configuration.
func (w *receivedWALInspection) checkCandidateSnapshot(row receivedWALRow) error {
	if row.Type != wal.SnapshotType || w.cut.GetIndex() != w.candidate {
		return nil
	}
	if row.Index > w.header.hardState.GetCommit() {
		return errors.Errorf("unowned WAL snapshot %d above commit %d", row.Index, w.header.hardState.GetCommit())
	}
	if row.Index != w.candidate {
		return nil
	}
	raw, err := w.spool.bytes(row)
	if err != nil {
		return err
	}
	var s walpb.Snapshot
	if err := proto.Unmarshal(raw, &s); err != nil {
		return errors.WithStack(err)
	}
	if s.GetTerm() != w.cut.GetTerm() || !proto.Equal(s.ConfState, w.cut.ConfState) {
		return errors.New("conflicting selected WAL snapshot")
	}
	return nil
}
