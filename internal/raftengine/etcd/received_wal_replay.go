package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"math"
	"os"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Replay both views of the physical journal. Native ReadAll truncates a
// dense slice relative to the selected segment and ignores entries <= cut.
// The effective physical stack truncates on every overwrite, including
// those below the cut. Neither view alone proves that they agree.
type receivedReplay struct {
	*receivedWALInspection
	identities   *receivedIdentities
	native       *os.File
	start        int64
	nativeLength uint64
	matched      bool
	top          receivedWALRow
}

func (w *receivedWALInspection) validate(root string, segments []string) error {
	if err := w.selectCut(); err != nil {
		return err
	}
	start, err := receivedStartSegment(segments, w.cut.GetIndex())
	if err != nil {
		return err
	}
	var scratch receivedScratch
	defer scratch.close()
	table, err := scratch.file(root)
	if err != nil {
		return err
	}
	ids, err := newReceivedIdentities(table, w.spool.rows)
	if err != nil {
		return err
	}
	native, err := scratch.file(root)
	if err != nil {
		return err
	}
	replay := &receivedReplay{receivedWALInspection: w, identities: ids, native: native, start: start}
	if err := replay.readJournal(); err != nil {
		return err
	}
	return replay.checkSuffix()
}

func (r *receivedReplay) readJournal() error {
	h := sha256.New()
	for n := int64(0); n < r.spool.rows; n++ {
		row, err := readReceivedRow(r.spool.journal, n, h)
		if err != nil {
			return err
		}
		if err := r.observeNative(row); err != nil {
			return err
		}
		if row.Type == wal.EntryType {
			if err := r.retain(row); err != nil {
				return err
			}
		}
	}
	if !bytes.Equal(h.Sum(nil), r.spool.journalHash.Sum(nil)) {
		return errors.New("received WAL scratch journal checksum mismatch")
	}
	return r.checkNativeHeader()
}

func (r *receivedReplay) checkNativeHeader() error {
	if !r.matched {
		return errors.WithStack(wal.ErrSnapshotNotFound)
	}
	if r.lastMetadata < r.start && len(r.header.metadata) != 0 {
		return errors.WithStack(wal.ErrMetadataConflict)
	}
	if r.lastState < r.start && !proto.Equal(r.header.hardState, &raftpb.HardState{}) {
		return errors.New("native WAL HardState differs from physical history")
	}
	return nil
}

func (r *receivedReplay) observeNative(row receivedWALRow) error {
	if err := r.checkCandidateSnapshot(row); err != nil {
		return err
	}
	if row.Segment < r.start {
		return nil
	}
	cut := r.cut.GetIndex()
	if row.Type == wal.SnapshotType {
		if row.Index == cut {
			if row.Term != r.cut.GetTerm() {
				return errors.WithStack(wal.ErrSnapshotMismatch)
			}
			r.matched = true
		}
		return nil
	}
	if row.Index <= cut {
		return nil
	}
	offset := row.Index - cut - 1
	if offset > r.nativeLength {
		return errors.WithStack(wal.ErrSliceOutOfRange)
	}
	r.nativeLength = offset + 1
	pos, err := receivedDigestOffset(offset)
	if err != nil {
		return err
	}
	_, err = r.native.WriteAt(row.Identity[:], pos)
	return errors.WithStack(err)
}

func (r *receivedReplay) retain(row receivedWALRow) error {
	id, _, err := r.identities.first(row.Index, row.Term, &row.Identity)
	if err != nil {
		return err
	}
	if id != row.Identity {
		return errors.Wrap(ErrOfflineBaseline, "conflicting WAL entries at the same index and term")
	}
	for r.spool.depth > 0 && r.top.Index >= row.Index {
		if err := r.pop(row.Commit); err != nil {
			return err
		}
	}
	if err := row.put(r.spool.stack, r.spool.depth, nil); err != nil {
		return err
	}
	r.top = row
	r.spool.depth++
	return nil
}

func (r *receivedReplay) pop(commit uint64) error {
	if r.top.Index <= commit {
		if _, _, err := r.identities.first(r.top.Index, 0, &r.top.Identity); err != nil {
			return err
		}
	}
	r.spool.depth--
	if r.spool.depth == 0 {
		return nil
	}
	top, err := readReceivedRow(r.spool.stack, r.spool.depth-1, nil)
	r.top = top
	return err
}

func (r *receivedReplay) checkSuffix() error {
	index, term := r.cut.GetIndex(), r.cut.GetTerm()
	h := sha256.New()
	for n := int64(0); n < r.spool.depth; n++ {
		row, err := readReceivedRow(r.spool.stack, n, nil)
		if err != nil {
			return err
		}
		if row.Index <= r.cut.GetIndex() {
			r.spool.prefixStart, r.spool.prefixEnd = n+1, n+1
			continue
		}
		if row.Index != index+1 || row.Term < term {
			return errors.Wrapf(ErrOfflineBaseline, "discontinuous WAL suffix or regressing term at %d", row.Index)
		}
		index, term = row.Index, row.Term
		if err := r.checkIdentity(row); err != nil {
			return err
		}
		if err := r.bindPrefix(n, row, h); err != nil {
			return err
		}
	}
	copy(r.spool.prefixHash[:], h.Sum(nil))
	return r.checkCoverage(index)
}

func (r *receivedReplay) checkCoverage(index uint64) error {
	if index < r.header.hardState.GetCommit() || index-r.cut.GetIndex() != r.nativeLength {
		return errors.Wrap(ErrOfflineBaseline, "effective WAL suffix differs from native replay or does not cover commit")
	}
	r.suffixLength = r.nativeLength
	return nil
}

func (r *receivedReplay) checkIdentity(row receivedWALRow) error {
	prior, seen, err := r.identities.first(row.Index, 0, nil)
	if err != nil {
		return err
	}
	if seen && prior != row.Identity {
		return errors.Wrapf(ErrOfflineBaseline, "committed entry %d displaced", row.Index)
	}
	var native [sha256.Size]byte
	offset, err := receivedDigestOffset(row.Index - r.cut.GetIndex() - 1)
	if err != nil {
		return err
	}
	if _, err := r.native.ReadAt(native[:], offset); err != nil {
		return errors.WithStack(err)
	}
	if native != row.Identity {
		return errors.Wrap(ErrOfflineBaseline, "native WAL entry differs from physical history")
	}
	return nil
}

func (r *receivedReplay) bindPrefix(n int64, row receivedWALRow, h hash.Hash) error {
	if row.Index > r.candidate || !r.reconstruct {
		return nil
	}
	// Seal the slot and exact protobuf bytes independently of subsequent
	// sibling reads. A damaged late batch can only affect an unselected WAL.
	raw, err := r.spool.bytes(row)
	if err != nil {
		return err
	}
	e, kind, err := decodeBaselineEntry(raw)
	if err != nil {
		return err
	}
	if r.replace {
		if err := checkReceivedRewriteSize(proto.Size(e)); err != nil {
			return err
		}
	}
	if sha256.Sum256(baselineEntryFrame(e, kind, sha256.Sum256(e.Data))) != row.Identity {
		return errors.New("received WAL spool identity mismatch")
	}
	var b [receivedRowSize]byte
	if _, err := binary.Encode(b[:], binary.BigEndian, &row); err != nil {
		return errors.WithStack(err)
	}
	_, _ = h.Write(b[:])
	r.spool.prefixEnd = n + 1
	return nil
}

func receivedDigestOffset(index uint64) (int64, error) {
	if index > math.MaxInt64/sha256.Size {
		return 0, errors.New("received WAL digest index too large")
	}
	return int64(index) * sha256.Size, nil
}
