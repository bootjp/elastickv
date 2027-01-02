package etcd

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	mvccWALV2SegmentDomain = "elastickv/mvcc/wal-physical-segment/v2\x00"
	mvccWALV2ListDomain    = "elastickv/mvcc/wal-physical-list/v2\x00"
	mvccWALFrameHeader     = 8
	mvccWALFrameSizeBits   = 56
	mvccWALFramePadFlag    = 0x80
)

const (
	mvccWALPreambleCRC = iota
	mvccWALPreambleMetadata
	mvccWALPreambleState
	mvccWALPreambleFull
)

var mvccWALV2CRC = crc32.MakeTable(crc32.Castagnoli)

// These hash contexts live only in memory.
func mvccWALV2Hash(domain string) hash.Hash {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	return h
}

func cloneMVCCWALV2Hash(h hash.Hash) (hash.Hash, error) {
	cloner, ok := h.(hash.Cloner)
	if !ok {
		return nil, errors.New("WAL v2 requires cloneable SHA-256 contexts")
	}
	copyOfHash, err := cloner.Clone()
	return copyOfHash, errors.WithStack(err)
}

type mvccWALV2Cursor struct {
	lastWriteBytes uint64
	boundary       mvccWALRecoveryBoundary
	sealed         hash.Hash
	active         hash.Hash
	segment        string
	end            int64
	crc            uint32
	metadata       []byte
	state          *raftpb.HardState
}

func (c *mvccWALV2Cursor) foldActive(h hash.Hash) {
	hashMVCCWALField(h, []byte(c.segment))
	_ = binary.Write(h, binary.BigEndian, c.end)
	var digest [sha256.Size]byte
	_, _ = h.Write(c.active.Sum(digest[:0]))
}

func (c *mvccWALV2Cursor) startSegment(name string) {
	if c.active != nil {
		c.foldActive(c.sealed)
	}
	c.active = mvccWALV2Hash(mvccWALV2SegmentDomain)
	c.segment, c.end = name, 0
}

func (c *mvccWALV2Cursor) physical() ([32]byte, error) {
	h, err := cloneMVCCWALV2Hash(c.sealed)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	c.foldActive(h)
	return [32]byte(h.Sum(nil)), nil
}

// scanMVCCWALV2 independently hashes the same frames for both versions.
// The v1 witness must match the full decoder, including during migration.
func scanMVCCWALV2(ctx context.Context, walDir string, b mvccWALRecoveryBoundary) (*mvccWALV2Cursor, error) {
	names, err := scanWALSegmentNames(walDir, true)
	if err != nil {
		return nil, err
	}
	first := slices.Index(names, b.FirstSegment)
	if first < 0 || names[len(names)-1] != b.LastSegment || b.LastRecordEnd <= 0 {
		return nil, fmt.Errorf("WAL segment window does not match the inspected boundary")
	}

	v1 := mvccWALV2Hash("elastickv/mvcc/wal-physical/v1\x00")
	cursor := &mvccWALV2Cursor{boundary: b, sealed: mvccWALV2Hash(mvccWALV2ListDomain)}
	for i, name := range names[first:] {
		last := name == b.LastSegment
		if err := cursor.scanSegment(ctx, filepath.Join(walDir, name), i == 0, last, b.LastRecordEnd, v1); err != nil {
			return nil, fmt.Errorf("scan WAL segment %s: %w", name, err)
		}
	}
	if err := cursor.verifyHardState(b); err != nil {
		return nil, err
	}
	if [32]byte(v1.Sum(nil)) != b.Physical {
		return nil, fmt.Errorf("WAL bytes changed since the v1 inspection")
	}
	return cursor, nil
}

func (c *mvccWALV2Cursor) scanSegment(ctx context.Context, path string, first, last bool, boundaryEnd int64, v1 hash.Hash) error {
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("WAL segment is not a regular file")
	}
	end := boundaryEnd
	if !last {
		end, err = mvccWALV2SealedEnd(ctx, f, info.Size())
		if err != nil {
			return err
		}
	}
	if end <= 0 || end > info.Size() {
		return fmt.Errorf("invalid WAL segment record end")
	}
	if err := c.scanFrames(ctx, f, first, end, v1); err != nil {
		return err
	}
	return baselineZeroTail(ctx, f, end)
}

// A sealed v1 segment can still contain alignment or preallocation after its
// logical end. Locate the end from frame headers so the v1 hash can prefix the
// length and still consume the exact same decoded bytes as the v2 hash.
func mvccWALV2SealedEnd(ctx context.Context, f *os.File, size int64) (int64, error) {
	var header [mvccWALFrameHeader]byte
	var offset int64
	for offset < size {
		if err := ctx.Err(); err != nil {
			return 0, errors.WithStack(err)
		}
		if _, err := f.ReadAt(header[:], offset); err != nil {
			return 0, errors.WithStack(err)
		}
		if header == ([mvccWALFrameHeader]byte{}) {
			break
		}
		record, padding, err := mvccWALV2FrameSize(header[:])
		if err != nil {
			return 0, err
		}
		span := mvccWALFrameHeader + record + padding
		if span > size-offset {
			return 0, io.ErrUnexpectedEOF
		}
		offset += span
	}
	return offset, nil
}

func (c *mvccWALV2Cursor) scanFrames(ctx context.Context, f *os.File, first bool, end int64, v1 hash.Hash) error {
	c.startSegment(filepath.Base(f.Name()))
	writeWALSegmentHeader(v1, f, end)
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, end), baselineCopyBufferBytes)
	var header [mvccWALFrameHeader]byte
	var body []byte
	records := 0
	for c.end < end {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		record, err := mvccWALV2ReadFrame(r, end-c.end, &header, &body)
		if err != nil {
			return err
		}
		if err := c.scanRecord(record, records, first); err != nil {
			return err
		}
		_, _ = v1.Write(header[:])
		_, _ = v1.Write(body)
		_, _ = c.active.Write(header[:])
		_, _ = c.active.Write(body)
		c.end += mvccWALFrameHeader + int64(len(body))
		records++
	}
	if records < mvccWALPreambleState {
		return fmt.Errorf("WAL segment is missing its preamble")
	}
	return nil
}

func mvccWALV2ReadFrame(r io.Reader, remaining int64, header *[mvccWALFrameHeader]byte, body *[]byte) (*walpb.Record, error) {
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, errors.WithStack(err)
	}
	size, padding, err := mvccWALV2FrameSize(header[:])
	if err != nil {
		return nil, err
	}
	if size+padding > remaining-mvccWALFrameHeader {
		return nil, io.ErrUnexpectedEOF
	}
	needed := int(size + padding)
	if cap(*body) < needed {
		*body = make([]byte, needed)
	} else {
		*body = (*body)[:needed]
	}
	if _, err := io.ReadFull(r, *body); err != nil {
		return nil, errors.WithStack(err)
	}
	return mvccWALV2DecodeFrame(*body, size)
}

func (c *mvccWALV2Cursor) scanRecord(rec *walpb.Record, position int, first bool) error {
	typ := rec.GetType()
	if position == mvccWALPreambleCRC {
		return c.scanCRC(rec, first)
	}
	if err := c.checkCRC(rec); err != nil {
		return err
	}
	if position == mvccWALPreambleMetadata {
		return c.scanMetadata(rec, first)
	}
	switch typ {
	case wal.EntryType:
		_, err := unmarshalBaselineWALEntry(rec.Data)
		return err
	case wal.SnapshotType:
		return errors.WithStack(proto.Unmarshal(rec.Data, new(walpb.Snapshot)))
	case wal.StateType:
		state := new(raftpb.HardState)
		if err := proto.Unmarshal(rec.Data, state); err != nil {
			return errors.WithStack(err)
		}
		c.state = state
		return nil
	default:
		return fmt.Errorf("unexpected WAL record type %d", typ)
	}
}

func (c *mvccWALV2Cursor) scanCRC(rec *walpb.Record, first bool) error {
	if rec.GetType() != wal.CrcType || len(rec.Data) != 0 {
		return fmt.Errorf("missing WAL segment CRC preamble")
	}
	if (!first && rec.GetCrc() != c.crc) || (first && c.segment == genesisWALSegment && rec.GetCrc() != 0) {
		return fmt.Errorf("invalid WAL segment CRC preamble")
	}
	c.crc = rec.GetCrc()
	return nil
}

func (c *mvccWALV2Cursor) scanMetadata(rec *walpb.Record, first bool) error {
	if rec.GetType() != wal.MetadataType || (!first && !bytes.Equal(rec.Data, c.metadata)) {
		return fmt.Errorf("invalid WAL segment metadata preamble")
	}
	if first {
		c.metadata = rec.Data
	}
	return nil
}

func (c *mvccWALV2Cursor) checkCRC(rec *walpb.Record) error {
	next := crc32.Update(c.crc, mvccWALV2CRC, rec.Data)
	if err := rec.Validate(next); err != nil {
		return errors.WithStack(err)
	}
	c.crc = next
	return nil
}

// Require the native encoder's little-endian length and alignment encoding.
func mvccWALV2FrameSize(header []byte) (size, padding int64, err error) {
	field := binary.LittleEndian.Uint64(header)
	size = int64(field & ((1 << mvccWALFrameSizeBits) - 1))
	padding = (mvccWALFrameHeader - size%mvccWALFrameHeader) % mvccWALFrameHeader
	flag := uint64(0)
	if padding != 0 {
		flag = mvccWALFramePadFlag | uint64(padding)
	}
	if size == 0 || field>>mvccWALFrameSizeBits != flag {
		return 0, 0, fmt.Errorf("invalid WAL frame length")
	}
	return size, padding, nil
}

func mvccWALV2DecodeFrame(body []byte, size int64) (*walpb.Record, error) {
	for _, b := range body[size:] {
		if b != 0 {
			return nil, fmt.Errorf("nonzero WAL frame padding")
		}
	}
	record := new(walpb.Record)
	if err := proto.Unmarshal(body[:size], record); err != nil {
		return nil, errors.WithStack(err)
	}
	if record.Type == nil || record.Crc == nil || len(record.ProtoReflect().GetUnknown()) != 0 {
		return nil, fmt.Errorf("unsupported WAL record envelope")
	}
	return record, nil
}

func (c *mvccWALV2Cursor) hardState() *raftpb.HardState {
	if c.state == nil {
		return new(raftpb.HardState)
	}
	return proto.CloneOf(c.state)
}

func (c *mvccWALV2Cursor) verifyHardState(b mvccWALRecoveryBoundary) error {
	digest, err := digestMVCCWALHardState(c.state)
	if err != nil {
		return err
	}
	if b.HardStateDigest != digest || b.Term != c.state.GetTerm() ||
		b.Vote != c.state.GetVote() || b.Commit != c.state.GetCommit() {
		return fmt.Errorf("WAL HardState does not match the boundary")
	}
	return nil
}

type mvccWALV2Observer struct {
	inspection  *walV2Scrubber
	written     uint64
	cursor      mvccWALV2Cursor
	preparation mvccWALPreparation
	entry       int
	stateSeen   bool
	cutRecords  int
	finished    bool
	err         error
}

func (c *mvccWALV2Cursor) observeSave(before mvccWALRecoveryBoundary, p mvccWALPreparation) (*mvccWALV2Observer, error) {
	verified := c.boundary
	var err error
	verified.Physical, err = c.physical()
	if err != nil {
		return nil, err
	}
	if before != verified || len(p.Snapshot) != 0 ||
		p.After.SnapshotIndex != before.SnapshotIndex || p.After.SnapshotTerm != before.SnapshotTerm ||
		p.After.BaseDigest != before.BaseDigest {
		return nil, fmt.Errorf("WAL observer requires the authenticated prefix and a regular save")
	}
	o := &mvccWALV2Observer{cursor: *c, preparation: p, cutRecords: -1}
	o.cursor.sealed, err = cloneMVCCWALV2Hash(c.sealed)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	o.cursor.active, err = cloneMVCCWALV2Hash(c.active)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return o, nil
}

func (o *mvccWALV2Observer) observe(segment string, offset int64, typ int64, payload, frame []byte) error {
	if o.finished {
		return fmt.Errorf("WAL observer already finalized")
	}
	if o.err == nil {
		o.err = o.observeFrame(segment, offset, typ, payload, frame)
	}
	return o.err
}

func (o *mvccWALV2Observer) observeFrame(segment string, offset int64, typ int64, payload, frame []byte) error {
	record, err := mvccWALV2ObservedRecord(typ, payload, frame)
	if err != nil {
		return err
	}
	c := &o.cursor
	if segment != c.segment {
		if err := o.startCut(segment, offset); err != nil {
			return err
		}
	}
	if offset != c.end || int64(len(frame)) > math.MaxInt64-c.end {
		return fmt.Errorf("WAL observer frame is outside the next record position")
	}
	if o.cutRecords >= 0 {
		err = o.observeCutRecord(record)
	} else {
		err = o.observeUpdateRecord(record)
	}
	if err != nil {
		return err
	}
	_, _ = c.active.Write(frame)
	c.end += int64(len(frame))
	o.written += uint64(len(frame))
	o.inspection.observeBytesLocked(o.written)
	return nil
}

func mvccWALV2ObservedRecord(typ int64, payload, frame []byte) (*walpb.Record, error) {
	if len(frame) < mvccWALFrameHeader {
		return nil, io.ErrUnexpectedEOF
	}
	size, padding, err := mvccWALV2FrameSize(frame[:mvccWALFrameHeader])
	if err != nil {
		return nil, err
	}
	if mvccWALFrameHeader+size+padding != int64(len(frame)) {
		return nil, fmt.Errorf("incomplete WAL observer frame")
	}
	record, err := mvccWALV2DecodeFrame(frame[mvccWALFrameHeader:], size)
	if err != nil {
		return nil, err
	}
	if typ != record.GetType() || !bytes.Equal(payload, record.Data) {
		return nil, fmt.Errorf("WAL observer frame does not match the reported record")
	}
	return record, nil
}

func (o *mvccWALV2Observer) updateComplete() bool {
	return o.entry == len(o.preparation.Entries) &&
		o.stateSeen == (len(o.preparation.State) != 0)
}

func (o *mvccWALV2Observer) observeUpdateRecord(record *walpb.Record) error {
	switch record.GetType() {
	case wal.EntryType:
		if o.stateSeen || o.entry >= len(o.preparation.Entries) ||
			!bytes.Equal(record.Data, o.preparation.Entries[o.entry]) {
			return fmt.Errorf("WAL observer entry differs from the prepared update")
		}
		o.entry++
	case wal.StateType:
		if err := o.observeUpdateHardState(record.Data); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unexpected WAL save record type %d", record.GetType())
	}
	return o.cursor.checkCRC(record)
}

func (o *mvccWALV2Observer) observeUpdateHardState(data []byte) error {
	if o.stateSeen || o.entry != len(o.preparation.Entries) || len(o.preparation.State) == 0 ||
		!bytes.Equal(data, o.preparation.State) {
		return fmt.Errorf("WAL observer HardState differs from the prepared update")
	}
	o.stateSeen = true
	state := new(raftpb.HardState)
	if err := proto.Unmarshal(data, state); err != nil {
		return errors.WithStack(err)
	}
	if raftHardStateEmpty(state) {
		return fmt.Errorf("native WAL save emitted an empty HardState")
	}
	o.cursor.state = state
	return nil
}

func (o *mvccWALV2Observer) startCut(name string, offset int64) error {
	if o.cutRecords >= 0 || !o.updateComplete() || offset != 0 || (!o.stateSeen && o.entry == 0) {
		return fmt.Errorf("unexpected WAL segment cut")
	}
	var sequence uint64
	if _, err := fmt.Sscanf(o.cursor.segment, "%016x-", &sequence); err != nil {
		return errors.WithStack(err)
	}
	last := o.preparation.After.Last
	if sequence == math.MaxUint64 || last == math.MaxUint64 ||
		name != fmt.Sprintf("%016x-%016x.wal", sequence+1, last+1) {
		return fmt.Errorf("invalid WAL segment identity at cut")
	}
	o.cursor.startSegment(name)
	o.cutRecords = 0
	return nil
}

func (o *mvccWALV2Observer) observeCutRecord(record *walpb.Record) error {
	c := &o.cursor
	switch o.cutRecords {
	case mvccWALPreambleCRC:
		if err := c.scanCRC(record, false); err != nil {
			return err
		}
	case mvccWALPreambleMetadata:
		if err := c.scanMetadata(record, false); err != nil {
			return err
		}
	case mvccWALPreambleState:
		if err := c.validateCutHardState(record); err != nil {
			return err
		}
	default:
		return fmt.Errorf("extra WAL cut record")
	}
	o.cutRecords++
	return c.checkCRC(record)
}

func (c *mvccWALV2Cursor) validateCutHardState(record *walpb.Record) error {
	if record.GetType() != wal.StateType || raftHardStateEmpty(c.state) {
		return fmt.Errorf("invalid WAL cut HardState record")
	}
	want, err := proto.MarshalOptions{Deterministic: true}.Marshal(c.state)
	if err != nil {
		return errors.WithStack(err)
	}
	if !bytes.Equal(record.Data, want) {
		return fmt.Errorf("WAL cut HardState differs from the prepared result")
	}
	return nil
}

func (o *mvccWALV2Observer) finish() (mvccWALRecoveryBoundary, *mvccWALV2Cursor, error) {
	if o.err != nil {
		return mvccWALRecoveryBoundary{}, nil, o.err
	}
	if !o.updateComplete() || !o.cutComplete() {
		return mvccWALRecoveryBoundary{}, nil, fmt.Errorf("incomplete WAL observer output")
	}
	after := o.preparation.After
	if err := o.cursor.verifyHardState(after); err != nil {
		return mvccWALRecoveryBoundary{}, nil, err
	}
	after.FirstSegment = o.cursor.boundary.FirstSegment
	after.LastSegment = o.cursor.segment
	after.LastRecordEnd = o.cursor.end
	var err error
	after.Physical, err = o.cursor.physical()
	if err != nil {
		return mvccWALRecoveryBoundary{}, nil, err
	}
	o.cursor.boundary = after
	o.cursor.lastWriteBytes = o.written
	o.finished = true
	return after, &o.cursor, nil
}

func (o *mvccWALV2Observer) cutComplete() bool {
	if o.cutRecords < 0 {
		return true
	}
	if raftHardStateEmpty(o.cursor.state) {
		return o.cutRecords == mvccWALPreambleState
	}
	return o.cutRecords == mvccWALPreambleFull
}
