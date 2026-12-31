package etcd

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"golang.org/x/time/rate"
)

type mvccWALV2PinnedSegment struct {
	name string
	file *os.File
	info os.FileInfo
}

// This cursor comes from disk inspection, independently of the writer.
// Continue a copy from the verified record boundary at the byte limit.
// An empty prefix starts at the first retained segment.
type walV2VerifiedPrefix struct {
	receipt mvccWALRecoveryReceipt
	cursor  *mvccWALV2Cursor
}

func (v walV2VerifiedPrefix) verifyLocked(ctx context.Context, j *mvccWALJournal) (_ *mvccWALV2Cursor, err error) {
	first := j.current.Boundary.FirstSegment
	var cursor mvccWALV2Cursor
	if v.cursor == nil {
		cursor.sealed = mvccWALV2Hash(mvccWALV2ListDomain)
	} else {
		if err := checkMVCCWALV2ScrubContinuation(v.receipt, j.current); err != nil {
			return nil, err
		}
		first = v.receipt.Boundary.LastSegment
		cursor = *v.cursor
		cursor.sealed, err = cloneMVCCWALV2Hash(cursor.sealed)
		if err != nil {
			return nil, err
		}
		cursor.active, err = cloneMVCCWALV2Hash(cursor.active)
		if err != nil {
			return nil, err
		}
	}
	pin, err := pinMVCCWALV2From(ctx, j, first)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, pin.close()) }()
	if err := pin.scanCommitted(ctx, nil, &cursor); err != nil {
		return nil, err
	}
	if err := baselineZeroTail(ctx, pin.active().file, pin.receipt.Boundary.LastRecordEnd); err != nil {
		return nil, err
	}
	if err := pin.checkLocked(j); err != nil {
		return nil, err
	}
	return &cursor, nil
}

// A pin belongs to one journal and one inspection. The caller joins scan
// before checking the result or closing its descriptors.
type mvccWALV2Pin struct {
	owner           *mvccWALJournal
	receipt         mvccWALRecoveryReceipt
	dir             *os.Root
	dirInfo         os.FileInfo
	segments        []mvccWALV2PinnedSegment
	scanned         context.Context
	limiter         *rate.Limiter
	cursor          *mvccWALV2Cursor
	paddingVerified bool
}

func pinMVCCWALV2(ctx context.Context, j *mvccWALJournal) (*mvccWALV2Pin, error) {
	return pinMVCCWALV2From(ctx, j, j.current.Boundary.FirstSegment)
}

func pinMVCCWALV2From(ctx context.Context, j *mvccWALJournal, first string) (_ *mvccWALV2Pin, err error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := verifyMVCCWALV2ScrubHead(j); err != nil {
		return nil, err
	}
	walDir := filepath.Join(j.dir, walDirName)
	names, err := mvccWALV2ScrubWindow(walDir, j.current.Boundary)
	if err != nil {
		return nil, err
	}
	start := slices.Index(names, first)
	if start < 0 {
		return nil, errors.New("WAL scrub continuation segment is missing")
	}
	root, err := os.OpenRoot(walDir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	pin := &mvccWALV2Pin{owner: j, receipt: j.current, dir: root}
	defer func() {
		if err != nil {
			err = errors.Join(err, pin.close())
		}
	}()
	pin.dirInfo, err = root.Stat(".")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := pin.openSegments(ctx, names[start:]); err != nil {
		return nil, err
	}
	return pin, nil
}

func (p *mvccWALV2Pin) openSegments(ctx context.Context, names []string) error {
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := p.addSegment(name); err != nil {
			return err
		}
	}
	// As in baselineZeroTail, EOF or a full zero frame header is required.
	n := p.active().info.Size() - p.receipt.Boundary.LastRecordEnd
	if n < 0 || n > 0 && n < mvccWALFrameHeader {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func verifyMVCCWALV2ScrubHead(j *mvccWALJournal) error {
	if j.pending || j.current.Version != mvccWALV2 {
		return errors.New("WAL scrub requires a settled v2 receipt")
	}
	var disk mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &disk); err != nil {
		return errors.Wrap(err, "read WAL scrub receipt")
	}
	if disk != j.current {
		return errors.New("on-disk WAL receipt differs from the current journal")
	}
	// A received snapshot may have advanced the live generation since the
	// initial certificate. Recovery has already validated that transition.
	c := j.certificate
	return disk.verify(c.keyID, c.key, j.current.Binding, c.receipt.Activation, j.current.Boundary)
}

func mvccWALV2ScrubWindow(dir string, b mvccWALRecoveryBoundary) ([]string, error) {
	names, err := scanWALSegmentNames(dir, true)
	if err != nil {
		return nil, err
	}
	first := slices.Index(names, b.FirstSegment)
	if first < 0 || names[len(names)-1] != b.LastSegment || b.LastRecordEnd <= 0 {
		return nil, errors.New("WAL scrub segment window differs from the receipt")
	}
	return names[first:], nil
}

func (p *mvccWALV2Pin) addSegment(name string) (err error) {
	before, err := p.dir.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !before.Mode().IsRegular() {
		return errors.New("WAL scrub segment is not a regular file")
	}
	file, err := p.dir.Open(name)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, file.Close())
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(before, info) {
		return errors.New("WAL scrub segment changed while acquiring its descriptor")
	}
	p.segments = append(p.segments, mvccWALV2PinnedSegment{name: name, file: file, info: info})
	return nil
}

func (p *mvccWALV2Pin) active() mvccWALV2PinnedSegment {
	return p.segments[len(p.segments)-1]
}

func (p *mvccWALV2Pin) close() error {
	var err error
	for _, segment := range p.segments {
		err = errors.Join(err, segment.file.Close())
	}
	p.segments = nil
	p.scanned = nil
	if p.dir != nil {
		err = errors.Join(err, p.dir.Close())
		p.dir = nil
	}
	return err
}

func (p *mvccWALV2Pin) scan(ctx context.Context, bytesPerSecond int64) error {
	p.scanned = nil
	p.cursor = nil
	p.paddingVerified = false
	if len(p.segments) == 0 || bytesPerSecond <= 0 {
		return errors.New("WAL scrub requires open descriptors and a positive read rate")
	}
	burst := int(min(bytesPerSecond, baselineCopyBufferBytes))
	limit := rate.NewLimiter(rate.Limit(bytesPerSecond), burst)
	cursor := mvccWALV2Cursor{sealed: mvccWALV2Hash(mvccWALV2ListDomain)}
	if err := p.scanCommitted(ctx, limit, &cursor); err != nil {
		return err
	}
	p.limiter = limit
	return nil
}

func (p *mvccWALV2Pin) scanCommitted(ctx context.Context, limit *rate.Limiter, cursor *mvccWALV2Cursor) error {
	for _, segment := range p.segments {
		sealed := segment.name != p.receipt.Boundary.LastSegment
		end := p.receipt.Boundary.LastRecordEnd
		if sealed {
			end = segment.info.Size()
		}
		if cursor.segment != segment.name {
			cursor.startSegment(segment.name)
		}
		if end < cursor.end {
			return io.ErrUnexpectedEOF
		}
		length := end - cursor.end
		var reader io.Reader = io.NewSectionReader(segment.file, cursor.end, length)
		if limit != nil {
			reader = &mvccWALV2ScrubReader{ctx: ctx, limit: limit, source: reader, remaining: length}
		} else {
			reader = migrationContextReader{ctx: ctx, r: reader}
		}
		if err := scanMVCCWALV2PinnedSegment(cursor, bufio.NewReaderSize(reader, baselineCopyBufferBytes), end, sealed); err != nil {
			return errors.Wrapf(err, "scrub WAL segment %s", segment.name)
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	physical, err := cursor.physical()
	if err != nil {
		return err
	}
	if physical != p.receipt.Boundary.Physical {
		return errors.New("pinned WAL digest differs from its authenticated receipt")
	}
	p.cursor = cursor
	p.scanned = ctx
	return nil
}

type mvccWALV2ScrubReader struct {
	ctx       context.Context
	limit     *rate.Limiter
	source    io.Reader
	remaining int64
}

func (r *mvccWALV2ScrubReader) Read(dst []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	size := int(min(int64(len(dst)), r.remaining, int64(r.limit.Burst())))
	if err := r.limit.WaitN(r.ctx, size); err != nil {
		if ctxErr := r.ctx.Err(); ctxErr != nil {
			return 0, errors.WithStack(ctxErr)
		}
		return 0, errors.WithStack(err)
	}
	n, err := r.source.Read(dst[:size])
	r.remaining -= int64(n)
	if err == io.EOF && r.remaining > 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, errors.WithStack(err)
}

// A matching digest authenticates every frame byte against the receipt.
// Read frame lengths to locate a sealed file's logical end without allocating
// memory in proportion to the size of any individual record.
func scanMVCCWALV2PinnedSegment(cursor *mvccWALV2Cursor, reader *bufio.Reader, end int64, sealed bool) error {
	var zeroHeader [mvccWALFrameHeader]byte
	buffer := make([]byte, baselineCopyBufferBytes)
	for cursor.end < end {
		header, err := reader.Peek(mvccWALFrameHeader)
		if err != nil {
			return errors.WithStack(err)
		}
		if sealed && bytes.Equal(header, zeroHeader[:]) {
			return verifyMVCCWALV2PinnedZeroTail(reader, end-cursor.end)
		}
		size, pad, err := mvccWALV2FrameSize(header)
		if err != nil {
			return err
		}
		length := mvccWALFrameHeader + size + pad
		if length > end-cursor.end {
			return io.ErrUnexpectedEOF
		}
		n, err := io.CopyBuffer(cursor.active, io.LimitReader(reader, length), buffer)
		if err != nil {
			return errors.WithStack(err)
		}
		if n != length {
			return io.ErrUnexpectedEOF
		}
		cursor.end += length
	}
	return nil
}

func verifyMVCCWALV2PinnedZeroTail(reader io.Reader, length int64) error {
	buffer := make([]byte, baselineCopyBufferBytes)
	zero := make([]byte, len(buffer))
	for length > 0 {
		chunk := buffer[:min(length, int64(len(buffer)))]
		if _, err := io.ReadFull(reader, chunk); err != nil {
			return errors.WithStack(err)
		}
		if !bytes.Equal(chunk, zero[:len(chunk)]) {
			return errors.New("nonzero data after sealed WAL end")
		}
		length -= int64(len(chunk))
	}
	return nil
}

// checkLocked verifies the paths and receipt after the scan has finished
// and while the writer is quiescent.
// A later save may extend or seal the pinned tail. Those later bytes belong to
// a future inspection. This check never advances the authenticated receipt.
func (p *mvccWALV2Pin) checkLocked(j *mvccWALJournal) error {
	if p.owner != j || p.scanned == nil {
		return errors.New("WAL scrub pin does not belong to the settled inspection")
	}
	if err := p.scanned.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := verifyMVCCWALV2ScrubHead(j); err != nil {
		return err
	}
	if err := p.checkHead(j.current); err != nil {
		return err
	}
	if err := p.checkPaths(j); err != nil {
		return err
	}
	if err := p.checkPaddingCoverage(j.current.Boundary); err != nil {
		return err
	}

	return errors.WithStack(p.scanned.Err())
}

func (p *mvccWALV2Pin) checkHead(current mvccWALRecoveryReceipt) error {
	return checkMVCCWALV2ScrubContinuation(p.receipt, current)
}

func checkMVCCWALV2ScrubContinuation(previous, current mvccWALRecoveryReceipt) error {
	b, prior := current.Boundary, previous.Boundary
	if current.Binding != previous.Binding || current.Sequence < previous.Sequence ||
		b.FirstSegment != prior.FirstSegment || b.BaseDigest != prior.BaseDigest {
		return errors.New("WAL scrub generation or retained base changed")
	}
	if current.Sequence == previous.Sequence && current != previous {
		return errors.New("WAL scrub receipt changed at the pinned sequence")
	}
	if b.LastSegment < prior.LastSegment ||
		(b.LastSegment == prior.LastSegment && b.LastRecordEnd < prior.LastRecordEnd) {
		return errors.New("WAL scrub boundary moved behind the pinned end")
	}
	return nil
}

func (p *mvccWALV2Pin) checkPaths(j *mvccWALJournal) error {
	walDir := filepath.Join(j.dir, walDirName)
	currentDir, err := atomicdir.Lstat(walDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(p.dirInfo, currentDir) {
		return errors.New("WAL scrub directory identity changed")
	}
	if _, err := mvccWALV2ScrubWindow(walDir, j.current.Boundary); err != nil {
		return err
	}
	for _, segment := range p.segments {
		if err := p.checkSegment(segment, j.current == p.receipt); err != nil {
			return errors.Wrapf(err, "check pinned WAL segment %s", segment.name)
		}
	}
	return nil
}

func (p *mvccWALV2Pin) checkPaddingCoverage(live mvccWALRecoveryBoundary) error {
	active := p.active()
	if !p.paddingVerified || live.LastSegment != active.name {
		return nil
	}
	info, err := active.file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	remaining := info.Size() - live.LastRecordEnd
	if remaining < 0 || remaining > 0 && remaining < mvccWALFrameHeader {
		return io.ErrUnexpectedEOF
	}
	// If the file grew, the old scan did not cover any new padding.
	p.paddingVerified = remaining == 0 || info.Size() <= active.info.Size()
	return nil
}

func (p *mvccWALV2Pin) checkSegment(seg mvccWALV2PinnedSegment, quiescent bool) error {
	path, err := p.dir.Lstat(seg.name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !path.Mode().IsRegular() || !os.SameFile(seg.info, path) {
		return errors.New("WAL scrub file identity changed")
	}
	if seg.name != p.receipt.Boundary.LastSegment || quiescent {
		if path.Size() != seg.info.Size() || !path.ModTime().Equal(seg.info.ModTime()) {
			return errors.New("pinned WAL file changed")
		}
	}
	if seg.name == p.receipt.Boundary.LastSegment && path.Size() < p.receipt.Boundary.LastRecordEnd {
		return fmt.Errorf("pinned WAL tail is shorter than its authenticated end: %w", io.ErrUnexpectedEOF)
	}
	return nil
}

// Verify padding from the end of the pinned file towards the live record end.
// An append can shrink this range but cannot invalidate a check of bytes that
// are still padding. Bytes written after pinning remain charged to the writer:
// this scan only authenticates records through the pinned receipt.
func (p *mvccWALV2Pin) scanActiveTail(s *nativeRaftStorage) error {
	buf := make([]byte, min(baselineCopyBufferBytes, p.limiter.Burst()))
	zero := make([]byte, len(buf))
	segment := p.active()
	pinnedEnd := p.receipt.Boundary.LastRecordEnd
	for end := segment.info.Size(); ; {
		n := int(min(end-pinnedEnd, int64(len(buf))))
		if err := p.lockForTailChunk(s, n); err != nil {
			return err
		}
		live := p.owner.current.Boundary
		if s.mvccJournal != p.owner || p.owner.pending || live.LastSegment != segment.name {
			s.mu.Unlock()
			return nil
		}
		if live.LastRecordEnd < pinnedEnd {
			s.mu.Unlock()
			return errors.New("WAL scrub boundary moved behind the pinned end")
		}
		start := max(end-int64(n), live.LastRecordEnd)
		n = int(max(end-start, 0))
		_, err := segment.file.ReadAt(buf[:n], start)
		s.mu.Unlock()
		if err != nil {
			return errors.WithStack(err)
		}
		if !bytes.Equal(buf[:n], zero[:n]) {
			return errors.New("nonzero data after WAL end")
		}
		if start == live.LastRecordEnd {
			p.paddingVerified = true
			return nil
		}
		end = start
	}
}

func (p *mvccWALV2Pin) lockForTailChunk(s *nativeRaftStorage, size int) error {
	if err := p.limiter.WaitN(p.scanned, size); err != nil {
		return errors.WithStack(err)
	}
	// The owner can cancel and join this scan while holding mu.
	for !s.mu.TryLock() {
		select {
		case <-p.scanned.Done():
			return errors.WithStack(p.scanned.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}
