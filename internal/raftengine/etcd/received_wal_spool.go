package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"hash/maphash"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// All files share the Raft filesystem. Only the open descriptors own them:
// neither a process crash nor a cold open can mistake scratch for a WAL.
type receivedScratch struct {
	files []*os.File
}

const receivedScratchPrefix = ".received-inspect-"

var errReceivedPreflightCapacity = errors.New("insufficient capacity for received snapshot inspection")

// The replay index uses os.File directly. Its unlinked descriptor retains
// the scratch path in PathError, including on a delayed allocation failure.
func classifyReceivedScratchError(root string, err error) error {
	var op *os.PathError
	if errors.As(err, &op) && (errors.Is(op.Err, syscall.ENOSPC) || errors.Is(op.Err, syscall.EDQUOT)) &&
		filepath.Dir(op.Path) == filepath.Clean(root) && strings.HasPrefix(filepath.Base(op.Path), receivedScratchPrefix) {
		return errors.Join(errReceivedPreflightCapacity, err)
	}
	return err
}

func (s *receivedScratch) file(root string) (*os.File, error) {
	f, err := os.CreateTemp(root, receivedScratchPrefix+"*")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := os.Remove(f.Name()); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	s.files = append(s.files, f)
	return f, nil
}

func (s *receivedScratch) close() error {
	var err error
	for _, f := range s.files {
		err = errors.Join(err, f.Close())
	}
	s.files = nil
	return err
}

// The journal and effective stack use the same fixed-width rows. A stack pop
// only moves the logical end. Raw bytes are append-only and never remapped.
type receivedWALRow struct {
	Index, Term, Commit uint64
	Segment, Offset     int64
	Length              int64
	Type                int64
	Identity, Raw       [sha256.Size]byte
}

const receivedRowSize = 7*8 + 2*sha256.Size

var writeReceivedRowAt = (*os.File).WriteAt

func (r *receivedWALRow) put(f *os.File, n int64, h hash.Hash) error {
	var b [receivedRowSize]byte
	if _, err := binary.Encode(b[:], binary.BigEndian, r); err != nil {
		return errors.WithStack(err)
	}
	if h != nil {
		_, _ = h.Write(b[:])
	}
	_, err := writeReceivedRowAt(f, b[:], n*receivedRowSize)
	return errors.WithStack(err)
}

func readReceivedRow(f *os.File, n int64, h hash.Hash) (receivedWALRow, error) {
	var b [receivedRowSize]byte
	var row receivedWALRow
	if _, err := f.ReadAt(b[:], n*receivedRowSize); err != nil {
		return row, errors.WithStack(err)
	}
	if h != nil {
		_, _ = h.Write(b[:])
	}
	_, err := binary.Decode(b[:], binary.BigEndian, &row)
	return row, errors.WithStack(err)
}

type receivedWALSpool struct {
	receivedScratch
	data, journal, stack   *os.File
	rows, depth, dataEnd   int64
	journalHash            hash.Hash
	prefixHash             [sha256.Size]byte
	prefixStart, prefixEnd int64
}

func newReceivedWALSpool(root string) (*receivedWALSpool, error) {
	s := &receivedWALSpool{journalHash: sha256.New()}
	for _, target := range []**os.File{&s.data, &s.journal, &s.stack} {
		var err error
		*target, err = s.file(root)
		if err != nil {
			return nil, errors.Join(err, s.close())
		}
	}
	return s, nil
}

func (s *receivedWALSpool) append(row receivedWALRow, raw []byte) error {
	row.Raw = sha256.Sum256(raw)
	if raw != nil {
		row.Offset, row.Length = s.dataEnd, int64(len(raw))
		n, err := s.data.WriteAt(raw, row.Offset)
		if err != nil {
			return errors.WithStack(err)
		}
		s.dataEnd += int64(n)
	}
	if err := row.put(s.journal, s.rows, s.journalHash); err != nil {
		return err
	}
	s.rows++
	return nil
}

func (s *receivedWALSpool) bytes(row receivedWALRow) ([]byte, error) {
	if row.Length < 0 || row.Length > receivedMaxFrame || row.Offset < 0 || row.Offset > s.dataEnd-row.Length {
		return nil, errors.New("invalid received WAL spool extent")
	}
	b := make([]byte, row.Length)
	if _, err := s.data.ReadAt(b, row.Offset); err != nil {
		return nil, errors.WithStack(err)
	}
	if sha256.Sum256(b) != row.Raw {
		return nil, errors.New("received WAL spool checksum mismatch")
	}
	return b, nil
}

// Capacity is known after the physical scan. At most two keys per entry
// (physical identity and first displaced committed identity), <= 50% load.
// Use a keyed hash so input indices do not determine collision chains.
type receivedIdentities struct {
	file  *os.File
	seed  maphash.Seed
	slots int64
	// Leaves contain slots. Each higher page contains the child digests.
	// Only the root digest and one reusable path live in memory.
	levels []receivedIdentityLevel
	root   [sha256.Size]byte
}

const receivedKeyBytes = 16
const receivedIdentitySize = receivedKeyBytes + sha256.Size
const receivedSlotsPerPage = 64
const receivedPageSize = receivedSlotsPerPage * receivedIdentitySize
const receivedPageChildren = receivedPageSize / sha256.Size

type receivedIdentityLevel struct {
	start, page int64
	data        [receivedPageSize]byte
}

var emptyReceivedPage = sha256.Sum256(make([]byte, receivedPageSize))

func newReceivedIdentities(f *os.File, count int64) (*receivedIdentities, error) {
	const slotsPerEntry = 4
	if count < 0 || count > (math.MaxInt64/receivedIdentitySize-1)/slotsPerEntry {
		return nil, errors.New("received WAL index capacity exceeded")
	}
	slots := count*slotsPerEntry + 1
	t := &receivedIdentities{file: f, seed: maphash.MakeSeed(), slots: slots}
	var extent int64
	for pages := (slots-1)/receivedSlotsPerPage + 1; ; pages = (pages-1)/receivedPageChildren + 1 {
		if pages > (math.MaxInt64-extent)/receivedPageSize {
			return nil, errors.New("received WAL index capacity exceeded")
		}
		t.levels = append(t.levels, receivedIdentityLevel{start: extent})
		extent += pages * receivedPageSize
		if pages == 1 {
			break
		}
	}
	if err := f.Truncate(extent); err != nil {
		return nil, errors.WithStack(err)
	}
	return t, nil
}

// A sparse zero page has a zero parent pointer. A previously occupied page
// must still match the digest installed in its authenticated parent.
func (t *receivedIdentities) readPage(page int64) error {
	for i := range t.levels {
		t.levels[i].page = page
		page /= receivedPageChildren
	}
	expected := t.root
	for i := len(t.levels) - 1; i >= 0; i-- {
		l := &t.levels[i]
		if _, err := t.file.ReadAt(l.data[:], l.start+l.page*receivedPageSize); err != nil {
			return errors.WithStack(err)
		}
		sum := sha256.Sum256(l.data[:])
		if expected == ([sha256.Size]byte{}) {
			expected = emptyReceivedPage
		}
		if expected != sum {
			return errors.New("received WAL identity page checksum mismatch")
		}
		if i > 0 {
			pos := t.levels[i-1].page % receivedPageChildren * sha256.Size
			copy(expected[:], l.data[pos:pos+sha256.Size])
		}
	}
	return nil
}

func (t *receivedIdentities) writePage() error {
	var sum [sha256.Size]byte
	for i := range t.levels {
		l := &t.levels[i]
		if i > 0 {
			pos := t.levels[i-1].page % receivedPageChildren * sha256.Size
			copy(l.data[pos:], sum[:])
		}
		sum = sha256.Sum256(l.data[:])
		if _, err := t.file.WriteAt(l.data[:], l.start+l.page*receivedPageSize); err != nil {
			return errors.WithStack(err)
		}
	}
	t.root = sum
	return nil
}

// A nil value is a lookup. Otherwise return the first value, inserting it if
// absent. Term zero is reserved for the first committed identity displaced.
func (t *receivedIdentities) first(index, term uint64, value *[sha256.Size]byte) ([sha256.Size]byte, bool, error) {
	var key [receivedKeyBytes]byte
	binary.BigEndian.PutUint64(key[:8], index)
	binary.BigEndian.PutUint64(key[8:], term)
	slot := int64(maphash.Bytes(t.seed, key[:])&math.MaxInt64) % t.slots
	var result [sha256.Size]byte
	page := int64(-1)
	for range t.slots {
		if slot/receivedSlotsPerPage != page {
			page = slot / receivedSlotsPerPage
			if err := t.readPage(page); err != nil {
				return result, false, err
			}
		}
		offset := slot % receivedSlotsPerPage * receivedIdentitySize
		data := t.levels[0].data[offset : offset+receivedIdentitySize]
		if bytes.Equal(data[:receivedKeyBytes], key[:]) {
			copy(result[:], data[receivedKeyBytes:])
			return result, true, nil
		}
		if binary.BigEndian.Uint64(data[:8]) == 0 {
			if value == nil {
				return result, false, nil
			}
			copy(data, key[:])
			copy(data[receivedKeyBytes:], value[:])
			return *value, false, t.writePage()
		}
		slot = (slot + 1) % t.slots
	}
	return result, false, errors.New("received WAL identity table full")
}

// Small entries also need a count limit: protobuf objects can cost more
// than their wire bytes. A single admissible record may form its own batch.
const receivedBatchBytes = 512 << 10
const receivedBatchEntries = 128

func (s *receivedWALSpool) stream(save func([]*raftpb.Entry) error) error {
	h := sha256.New()
	var batch []*raftpb.Entry
	var size int64
	for n := s.prefixStart; n < s.prefixEnd; n++ {
		row, err := readReceivedRow(s.stack, n, h)
		if err != nil {
			return err
		}
		entry, err := s.entry(row)
		if err != nil {
			return err
		}
		if len(batch) > 0 && (size+row.Length > receivedBatchBytes || len(batch) == receivedBatchEntries) {
			if err := save(batch); err != nil {
				return err
			}
			clear(batch)
			batch, size = batch[:0], 0
		}
		batch = append(batch, entry)
		size += row.Length
	}
	if !bytes.Equal(h.Sum(nil), s.prefixHash[:]) {
		return errors.New("received WAL spool index checksum mismatch")
	}
	if len(batch) == 0 {
		return nil
	}
	return save(batch)
}

func (s *receivedWALSpool) entry(row receivedWALRow) (*raftpb.Entry, error) {
	raw, err := s.bytes(row)
	if err != nil {
		return nil, err
	}
	entry := &raftpb.Entry{}
	if err := proto.Unmarshal(raw, entry); err != nil {
		return nil, errors.WithStack(err)
	}
	if entry.GetIndex() != row.Index || entry.GetTerm() != row.Term {
		return nil, errors.New("received WAL spool entry differs from index")
	}
	return entry, nil
}

func (s *receivedWALSpool) seal() error {
	return errors.Join(s.data.Sync(), s.stack.Sync(), s.journal.Sync())
}

// Keep the working budget independent of file size, including on a damaged
// length word. This limit also covers bytes read back from scratch.
const receivedMaxFrame = 1 << 20

var errReceivedFrameBudget = errors.Wrap(errReceivedPreflightCapacity, "received WAL frame exceeds inspection memory budget")
