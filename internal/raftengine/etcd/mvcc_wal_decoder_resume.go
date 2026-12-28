package etcd

import (
	"io"
	"maps"
	"os"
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
	if r == nil || len(names) != 1 {
		return false
	}
	name := names[0]
	return r.prefix != nil && r.prefix.boundary == r.before &&
		r.before.FirstSegment == name && r.before.LastSegment == name && r.before.LastRecordEnd > 0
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
	image.segmentPaths = []string{path}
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
