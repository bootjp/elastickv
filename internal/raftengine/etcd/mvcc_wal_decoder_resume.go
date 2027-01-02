package etcd

import (
	"io"
	"maps"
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

// The journal owns the decoded objects. Never persist or chain these caches.
type walDecodedPrefix struct {
	boundary mvccWALRecoveryBoundary
	image    *baselineWALImage
}

func (r *mvccWALSaveReadback) canResume(names []string) bool {
	if r == nil || r.prefix == nil || r.prefix.boundary != r.before || len(names) == 0 {
		return false
	}
	last := len(names) - 1
	return names[0] == r.before.FirstSegment && names[last] == r.before.LastSegment &&
		r.before.LastRecordEnd > 0 && r.prefix.image.matchesSegmentWindow(names, r.before.LastRecordEnd)
}

func (prev *baselineWALImage) matchesSegmentWindow(names []string, end int64) bool {
	last := len(names) - 1
	if prev == nil || len(prev.segmentPaths) != len(names) || len(prev.segmentEnds) != len(names) ||
		last < 0 || prev.segmentEnds[last] != end {
		return false
	}
	for i, path := range prev.segmentPaths {
		if filepath.Base(path) != names[i] {
			return false
		}
	}
	return true
}

// Rebuild the physical witness from disk in order. Only the decoded records
// are reused. A change to any sealed segment fails the check in finish.
func (r *mvccWALSaveReadback) resumeSegments(dir string, names []string, image *baselineWALImage) error {
	last := len(names) - 1
	for i, name := range names[:last] {
		path := filepath.Join(dir, name)
		image.segmentPaths = append(image.segmentPaths, path)
		if err := image.witnessSealedSegment(path, r.prefix.image.segmentEnds[i]); err != nil {
			return err
		}
	}
	return r.resume(filepath.Join(dir, names[last]), image)
}

func (w *baselineWALImage) witnessSealedSegment(path string, end int64) error {
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	return w.finishSegment(f, end, false)
}

// resume only constructs a candidate. finish must still authenticate every
// prior byte on disk before any decoded state can escape this call.
func (r *mvccWALSaveReadback) resume(path string, image *baselineWALImage) error {
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	start := r.before.LastRecordEnd
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if start < 0 || start > info.Size() {
		return errors.New("previous authenticated WAL boundary is missing")
	}
	prev := r.prefix.image
	image.segmentPaths = append(image.segmentPaths, path)
	image.metadataSeen, image.metadata = prev.metadataSeen, prev.metadata
	image.hardState, image.snapshots = prev.hardState, prev.snapshots
	image.entries, image.entryIndexes = maps.Clone(prev.entries), slices.Clone(prev.entryIndexes)
	remaining := info.Size() - start
	d := wal.NewDecoder(walSuffixReader{io.NewSectionReader(f, start, remaining), info})
	d.UpdateCRC(prev.lastCRC)
	for {
		record := new(walpb.Record)
		err := d.Decode(record)
		end := start + d.LastOffset()
		if errors.Is(err, io.EOF) {
			image.lastCRC = d.LastCRC()
			return r.finish(image)(f, end, false)
		}
		if err != nil {
			return errors.WithStack(err)
		}
		if err := r.observeTail(record, end); err != nil {
			return errors.WithStack(err)
		}
		if err := image.consume(record); err != nil {
			return errors.WithStack(err)
		}
	}
}

// etcd bounds frame allocations against FileInfo().Size() minus its
// decoder-relative offset. Both must use the same origin as Read.
type walSuffixReader struct {
	*io.SectionReader
	info os.FileInfo
}

type walSuffixInfo struct {
	os.FileInfo
	length int64
}

func (i walSuffixInfo) Size() int64 { return i.length }

func (r walSuffixReader) FileInfo() (os.FileInfo, error) {
	return walSuffixInfo{r.info, r.Size()}, nil
}

// Full decoding includes records covered by the snapshot. After validating the
// entire image, retain only the live suffix and discard the oversized maps.
// The CRC and physical witness still cover all bytes, including this prefix.
func (w *baselineWALImage) retainDecoderSuffix(entries []*raftpb.Entry) {
	w.entrySequence, w.entryDigests = nil, nil
	if len(w.entries) == len(entries) {
		return
	}
	w.entries = make(map[uint64]*raftpb.Entry, len(entries))
	w.entryIndexes = make([]uint64, len(entries))
	for i, entry := range entries {
		index := entry.GetIndex()
		w.entries[index] = entry
		w.entryIndexes[i] = index
	}
}

// Never trust the mutable projection for disk verification. Only after hashing
// the decoded entries may we reuse a separate, still equal projection. Ordinary
// saves keep the snapshot base fixed, so both slices use the same offsets.
func separateWALProjection(entries, priorLog []*raftpb.Entry, committed uint64) {
	for i := committed; i < uint64(len(entries)); i++ {
		if i < uint64(len(priorLog)) && priorLog[i] != entries[i] && proto.Equal(priorLog[i], entries[i]) {
			entries[i] = priorLog[i]
		} else {
			entries[i] = proto.CloneOf(entries[i])
		}
	}
}
