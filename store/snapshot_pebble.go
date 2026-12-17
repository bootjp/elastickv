package store

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// pebbleSnapshotMagic is the 8-byte header that identifies a native Pebble
// snapshot stream (format: magic + lastCommitTS + key-value entries).
//
// Format history / compatibility:
//
//	This magic prefix was introduced when the pebbleSnapshotMagic format was
//	first defined. Snapshots written by an older Pebble-backed store that pre-
//	dates this header (i.e. starting directly with lastCommitTS) do not contain
//	the magic bytes and cannot be restored via the native Pebble path; they
//	will fall through to the legacy-gob restore path and surface as a gob
//	decode error.
var pebbleSnapshotMagic = [8]byte{'E', 'K', 'V', 'P', 'B', 'B', 'L', '1'}
var pebbleSnapshotV2Magic = [8]byte{'E', 'K', 'V', 'P', 'B', 'B', 'L', '2'}

// ValidateControlSnapshotFormat recognizes store formats capable of carrying
// the complete replicated control namespace. Restore still validates the body.
func ValidateControlSnapshotFormat(r *bufio.Reader) error {
	const magicSize = len(pebbleSnapshotMagic)
	magic, err := r.Peek(magicSize)
	if err != nil {
		return errors.WithStack(err)
	}
	switch [magicSize]byte(magic) {
	case pebbleSnapshotMagic, pebbleSnapshotV2Magic, pebbleSSTIngestSnapshotMagic:
		return nil
	case mvccSnapshotMagic:
		const versionBytes = 4 // Little-endian uint32 after the magic.
		header, err := r.Peek(magicSize + versionBytes)
		if err != nil {
			return errors.WithStack(err)
		}
		version := binary.LittleEndian.Uint32(header[magicSize:])
		if version >= mvccSnapshotVersionV8 && version <= mvccSnapshotVersionV11 {
			return nil
		}
	}
	return errors.New("snapshot format lacks complete Raft control metadata")
}

type pebbleSnapshot struct {
	snapshot     *pebble.Snapshot
	keys         pebbleKeyFormat
	lastCommitTS uint64
	once         sync.Once
	err          error
}

func (f pebbleKeyFormat) newSnapshot(snapshot *pebble.Snapshot, lastCommitTS uint64) Snapshot {
	return &pebbleSnapshot{
		snapshot:     snapshot,
		keys:         f,
		lastCommitTS: lastCommitTS,
	}
}

func readPebbleSnapshotLastCommitTS(snapshot *pebble.Snapshot) (uint64, error) {
	return readPebbleUint64(snapshot, metaLastCommitTSBytes)
}

func (s *pebbleSnapshot) WriteTo(w io.Writer) (int64, error) {
	if s == nil || s.snapshot == nil {
		return 0, errors.New("snapshot is not available")
	}
	cw := &countingWriter{w: w}
	magic := pebbleSnapshotMagic
	if s.keys == pebbleMemComparableKeys {
		magic = pebbleSnapshotV2Magic
	}
	if _, err := cw.Write(magic[:]); err != nil {
		return cw.n, errors.WithStack(err)
	}
	if s.keys == pebbleMemComparableKeys {
		err := s.writeMemComparablePayload(cw)
		return cw.n, err
	}
	if err := binary.Write(cw, binary.LittleEndian, s.lastCommitTS); err != nil {
		return cw.n, errors.WithStack(err)
	}
	if err := s.keys.writePebbleSnapshotEntries(s.snapshot, cw); err != nil {
		return cw.n, err
	}
	return cw.n, nil
}

// Zero key length terminates the v2 stream. Include that marker and
// the watermark in the checksum so ending on a row boundary cannot publish
// an incomplete snapshot.
func (s *pebbleSnapshot) writeMemComparablePayload(w io.Writer) error {
	sum := sha256.New()
	body := io.MultiWriter(w, sum)
	if err := binary.Write(body, binary.LittleEndian, s.lastCommitTS); err != nil {
		return errors.WithStack(err)
	}
	if err := s.keys.writePebbleSnapshotEntries(s.snapshot, body); err != nil {
		return err
	}
	if err := binary.Write(body, binary.LittleEndian, uint64(0)); err != nil {
		return errors.WithStack(err)
	}
	_, err := w.Write(sum.Sum(nil))
	return errors.WithStack(err)
}

func (s *pebbleSnapshot) Close() error {
	if s == nil {
		return nil
	}
	s.once.Do(func() {
		if s.snapshot != nil {
			s.err = errors.WithStack(s.snapshot.Close())
			s.snapshot = nil
		}
	})
	return s.err
}

func (f pebbleKeyFormat) writePebbleSnapshotEntries(snap *pebble.Snapshot, w io.Writer) error {
	iter, err := snap.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}

	for iter.First(); iter.Valid(); iter.Next() {
		k := iter.Key()
		v := f.snapshotRetentionValue(k, iter.Value())

		if err := binary.Write(w, binary.LittleEndian, uint64(len(k))); err != nil {
			_ = iter.Close()
			return errors.WithStack(err)
		}
		if _, err := w.Write(k); err != nil {
			_ = iter.Close()
			return errors.WithStack(err)
		}
		if err := binary.Write(w, binary.LittleEndian, uint64(len(v))); err != nil {
			_ = iter.Close()
			return errors.WithStack(err)
		}
		if _, err := w.Write(v); err != nil {
			_ = iter.Close()
			return errors.WithStack(err)
		}
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return errors.WithStack(err)
	}
	return errors.WithStack(iter.Close())
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, errors.WithStack(err)
}
