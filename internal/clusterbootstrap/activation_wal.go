package clusterbootstrap

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Scan the pinned physical history, including records after the first commit.
type activationWALWindow struct {
	index     uint64
	candidate *raftpb.Entry
	committed bool
	crc       uint32
}

func readCommittedActivation(dir string, index uint64) (*raftpb.Entry, error) {
	names, err := activationWALSegments(dir)
	if err != nil || len(names) == 0 {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	w := activationWALWindow{index: index}
	reader := bufio.NewReaderSize(nil, activationWALBuffer)
	for _, name := range names {
		if err := w.readSegment(name, reader); err != nil {
			return nil, err
		}
	}
	if !w.committed {
		return nil, nil // Incoming certified snapshot may cover a slot beyond local commit.
	}
	return w.candidate, nil
}

const (
	activationWALBuffer   = 32 << 10
	activationHeaderLimit = 96
	walPaddingMask        = 7
	walRecordTypeTag      = 8
	walRecordCRCTag       = 16
	walRecordDataTag      = 26
	raftEntryTypeTag      = 8
	raftEntryTermTag      = 16
	raftEntryIndexTag     = 24
	raftEntryDataTag      = 34
	activationFrameLimit  = 18 << 20
)

var activationCRCTable = crc32.MakeTable(crc32.Castagnoli)

// ReadDir returns sorted names and preserves listing errors from the WAL root.
func activationWALSegments(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var segments []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".wal") {
			segments = append(segments, filepath.Join(dir, entry.Name()))
		}
	}
	return segments, nil
}

func (w *activationWALWindow) readSegment(name string, r *bufio.Reader) (retErr error) {
	f, err := os.Open(name)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, f.Close()) }()
	r.Reset(f)
	var header [8]byte
	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return errors.WithStack(err)
		}
		frame := binary.LittleEndian.Uint64(header[:])
		if frame == 0 {
			return nil
		}
		size, pad, err := activationFrameSize(frame)
		if err != nil {
			return err
		}
		if err := w.readFrame(r, size); err != nil {
			return err
		}
		if _, err := r.Discard(pad); err != nil {
			return errors.WithStack(err)
		}
	}
}

func activationFrameSize(frame uint64) (int64, int, error) {
	size := frame & (1<<56 - 1)
	pad := (-size) & walPaddingMask
	flags := pad
	if pad != 0 {
		flags |= 0x80
	}
	if size == 0 || frame>>56 != flags {
		return 0, 0, errors.New("invalid activation WAL frame")
	}
	return int64(size), int(pad), nil
}

// Canonical Entry frames have the payload last. Inspect their scalar header,
// then stream unrelated payloads through the rolling CRC without retaining them.
// Noncanonical layouts use the bounded protobuf decoder.
func (w *activationWALWindow) readFrame(r *bufio.Reader, size int64) error {
	head, err := r.Peek(int(min(size, activationHeaderLimit)))
	if err != nil {
		return errors.WithStack(err)
	}
	index, crc, offset, ok := activationFrameEntry(head, size)
	if ok && index > w.index {
		return w.streamEntryCRC(r, size, offset, crc)
	}
	return w.decodeFrame(r, size)
}
func (w *activationWALWindow) streamEntryCRC(r *bufio.Reader, size int64, offset int, want uint32) error {
	if _, err := r.Discard(offset); err != nil {
		return errors.WithStack(err)
	}
	for remaining := size - int64(offset); remaining > 0; {
		count := int(min(remaining, int64(r.Size())))
		data, err := r.Peek(count)
		if err != nil {
			return errors.WithStack(err)
		}
		w.crc = crc32.Update(w.crc, activationCRCTable, data)
		if _, err := r.Discard(count); err != nil {
			return errors.WithStack(err)
		}
		remaining -= int64(count)
	}
	if w.crc != want {
		return errors.WithStack(wal.ErrCRCMismatch)
	}
	return nil
}
func (w *activationWALWindow) decodeFrame(r *bufio.Reader, size int64) error {
	var err error
	if size > activationFrameLimit {
		return errors.New("activation backfill WAL frame exceeds budget")
	}
	var raw []byte
	if size <= int64(r.Size()) {
		raw, err = r.Peek(int(size))
	} else {
		raw = make([]byte, size)
		_, err = io.ReadFull(r, raw)
	}
	if err != nil {
		return errors.WithStack(err)
	}
	var rec walpb.Record
	if err := proto.Unmarshal(raw, &rec); err != nil {
		return errors.WithStack(err)
	}
	if size <= int64(r.Size()) {
		if _, err := r.Discard(int(size)); err != nil {
			return errors.WithStack(err)
		}
	}
	return w.checkRecord(&rec)
}
func (w *activationWALWindow) checkRecord(rec *walpb.Record) error {
	if rec.GetType() == wal.CrcType {
		if w.crc != 0 && w.crc != rec.GetCrc() {
			return errors.WithStack(wal.ErrCRCMismatch)
		}
		w.crc = rec.GetCrc()
		return nil
	}
	w.crc = crc32.Update(w.crc, activationCRCTable, rec.Data)
	if err := rec.Validate(w.crc); err != nil {
		return errors.WithStack(err)
	}
	return w.observe(rec)
}

// Accept the fast path only when field lengths prove there are no trailing
// fields that could override the index or payload.
func activationFrameEntry(head []byte, size int64) (uint64, uint32, int, bool) {
	wire := activationWireHeader{data: head, size: size}
	crc, start, ok := wire.record()
	if !ok {
		return 0, 0, 0, false
	}
	_, _ = wire.field(raftEntryTypeTag)
	_, _ = wire.field(raftEntryTermTag)
	index, ok := wire.field(raftEntryIndexTag)
	if !ok || int64(wire.pos) != size && !wire.finalBytes(raftEntryDataTag) {
		return 0, 0, 0, false
	}
	return index, crc, start, true
}

type activationWireHeader struct {
	data []byte
	size int64
	pos  int
}

func (h *activationWireHeader) field(tag byte) (uint64, bool) {
	if h.pos >= len(h.data) || h.data[h.pos] != tag {
		return 0, false
	}
	v, n := protowire.ConsumeVarint(h.data[h.pos+1:])
	if n < 0 {
		return 0, false
	}
	h.pos += 1 + n
	return v, true
}
func (h *activationWireHeader) finalBytes(tag byte) bool {
	length, ok := h.field(tag)
	remaining := h.size - int64(h.pos)
	return ok && remaining >= 0 && length == uint64(remaining)
}
func (h *activationWireHeader) record() (uint32, int, bool) {
	kind, ok := h.field(walRecordTypeTag)
	if !ok || kind != uint64(wal.EntryType) {
		return 0, 0, false
	}
	crc, ok := h.field(walRecordCRCTag)
	if !ok || crc > 1<<32-1 || !h.finalBytes(walRecordDataTag) {
		return 0, 0, false
	}
	return uint32(crc), h.pos, true
}

func boundActivationFrame(f *os.File, offset int64) error {
	const sizeMask = 1<<56 - 1
	// The decoder allocates a frame and protobuf copies. Refuse an oversized
	// historical record before either allocation.

	var length [8]byte
	n, err := f.ReadAt(length[:], offset)
	if n == 0 && errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if binary.LittleEndian.Uint64(length[:])&sizeMask > activationFrameLimit {
		return errors.New("activation backfill WAL frame exceeds budget")
	}
	return nil
}

func (w *activationWALWindow) observe(record *walpb.Record) error {
	switch record.GetType() {
	case wal.EntryType:
		return w.observeEntry(record.Data)
	case wal.SnapshotType:
		var cut walpb.Snapshot
		if err := proto.Unmarshal(record.Data, &cut); err != nil {
			return errors.WithStack(err)
		}
		if !w.committed && cut.GetIndex() >= w.index {
			w.candidate = nil
		}
	case wal.StateType:
		var hard raftpb.HardState
		if err := proto.Unmarshal(record.Data, &hard); err != nil {
			return errors.WithStack(err)
		}
		if w.committed && hard.GetCommit() < w.index {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		w.committed = hard.GetCommit() >= w.index
	}
	return nil
}

func (w *activationWALWindow) observeEntry(raw []byte) error {
	var entry raftpb.Entry
	if err := proto.Unmarshal(raw, &entry); err != nil {
		return errors.WithStack(err)
	}
	switch {
	case entry.GetIndex() > w.index:
	case w.committed:
		if entry.GetIndex() != w.index || !proto.Equal(&entry, w.candidate) {
			return errors.Wrap(raftbootstrap.ErrInconsistent, "rewrite of committed activation slot")
		}
	case entry.GetIndex() == w.index:
		w.candidate = &entry
	default:
		w.candidate = nil
	}
	return nil
}

// The native owner has already validated this generation against the configured
// identity. Read just its CRC and metadata records while it holds the root.
// In particular, never take the preparation pin from the incoming image.
func selectedPreparation(dir string, expected etcd.WALIdentity) (etcd.WALIdentity, error) {
	names, err := activationWALSegments(filepath.Join(dir, "wal"))
	if err != nil || len(names) == 0 {
		return expected, errors.Join(etcd.ErrWALIdentity, err)
	}
	f, err := os.Open(names[0])
	if err != nil {
		return expected, errors.WithStack(err)
	}
	defer f.Close()
	d := wal.NewDecoder(fileutil.NewFileReader(f))
	var rec walpb.Record
	for _, kind := range []int64{wal.CrcType, wal.MetadataType} {
		if err := boundActivationFrame(f, d.LastOffset()); err != nil {
			return expected, err
		}
		rec.Reset()
		if err := d.Decode(&rec); err != nil || rec.GetType() != kind {
			return expected, errors.Join(etcd.ErrWALIdentity, err)
		}
		if kind == wal.CrcType {
			d.UpdateCRC(rec.GetCrc())
		}
	}
	return decodeSelectedPreparation(rec.Data, expected)
}

func decodeSelectedPreparation(raw []byte, id etcd.WALIdentity) (etcd.WALIdentity, error) {
	prefix := append([]byte("EKVWID01"), id.Identity.Cluster[:]...)
	prefix = binary.BigEndian.AppendUint64(prefix, id.Identity.Group)
	prefix = binary.BigEndian.AppendUint64(prefix, id.NodeID)
	prefix = append(prefix, id.BaselineDigest[:]...)
	if bytes.HasPrefix(raw, []byte("EKVWID02")) && len(raw) == len(prefix)+2*sha256.Size {
		pin := raftbootstrap.Digest(raw[len(prefix) : len(prefix)+sha256.Size])
		if pin == (raftbootstrap.Digest{}) || id.PreparationDigest != (raftbootstrap.Digest{}) && id.PreparationDigest != pin {
			return id, errors.WithStack(etcd.ErrWALIdentity)
		}
		id.PreparationDigest = pin
		copy(prefix, "EKVWID02")
		prefix = append(prefix, pin[:]...)
	} else if id.PreparationDigest != (raftbootstrap.Digest{}) {
		return id, errors.WithStack(etcd.ErrWALIdentity)
	}
	checksum := sha256.Sum256(prefix)
	if !bytes.Equal(raw, append(prefix, checksum[:]...)) {
		return id, errors.WithStack(etcd.ErrWALIdentity)
	}
	return id, nil
}
