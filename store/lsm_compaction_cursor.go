package store

import (
	"bytes"
	"encoding/binary"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// The first eight bytes of the pending marker remain the retention timestamp
// read by older binaries. The optional tail is local scan progress.
const compactionCursorHeaderSize = timestampSize + 4

func snapshotRetentionValue(key, value []byte) []byte {
	return pebbleLegacyKeys.snapshotRetentionValue(key, value)
}

func (f pebbleKeyFormat) snapshotRetentionValue(key, value []byte) []byte {
	if bytes.Equal(key, f.meta(metaPendingMinRetainedTSBytes)) && len(value) > timestampSize {
		return value[:timestampSize]
	}
	return value
}

// A checkpoint points at the next unexamined physical key. If that key
// continues the previous user's version run, anchor identifies the retained
// version at or below the target.
type pebbleCompactionCursor struct {
	position []byte
	anchor   []byte
}

func (f pebbleKeyFormat) decodeCompactionCursor(data []byte, minTS uint64) pebbleCompactionCursor {
	// Missing, legacy, malformed, and superseded cursors restart the scan.
	if len(data) < compactionCursorHeaderSize || binary.LittleEndian.Uint64(data) != minTS {
		return pebbleCompactionCursor{}
	}
	size := int(binary.LittleEndian.Uint32(data[timestampSize:compactionCursorHeaderSize]))
	if size <= 0 || size > f.maxEncodedKeySize() || size > len(data)-compactionCursorHeaderSize {
		return pebbleCompactionCursor{}
	}
	position := data[compactionCursorHeaderSize : compactionCursorHeaderSize+size]
	anchor := data[compactionCursorHeaderSize+size:]
	if len(anchor) != 0 && !f.validCompactionAnchor(position, anchor, minTS) {
		return pebbleCompactionCursor{}
	}
	return pebbleCompactionCursor{position: bytes.Clone(position), anchor: bytes.Clone(anchor)}
}

func (f pebbleKeyFormat) validCompactionAnchor(position, anchor []byte, minTS uint64) bool {
	positionKey, _ := f.decode(position)
	anchorKey, anchorTS := f.decode(anchor)
	return anchorKey != nil && len(anchor) <= f.maxEncodedKeySize() &&
		bytes.Equal(anchorKey, positionKey) && anchorTS <= minTS && bytes.Compare(anchor, position) < 0
}

func readCompactionCursor(snap *pebble.Snapshot, minTS uint64) (pebbleCompactionCursor, error) {
	return pebbleLegacyKeys.readCompactionCursor(snap, minTS)
}

func (f pebbleKeyFormat) readCompactionCursor(snap *pebble.Snapshot, minTS uint64) (pebbleCompactionCursor, error) {
	data, closer, err := snap.Get(f.meta(metaPendingMinRetainedTSBytes))
	if errors.Is(err, pebble.ErrNotFound) {
		return pebbleCompactionCursor{}, nil
	}
	if err != nil {
		return pebbleCompactionCursor{}, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	cursor := f.decodeCompactionCursor(data, minTS)
	if len(cursor.anchor) == 0 {
		return cursor, nil
	}

	// Other maintenance can remove an anchor between invocations. In that
	// case keep a new anchor rather than deleting the next old version.
	_, anchorCloser, err := snap.Get(cursor.anchor)
	if errors.Is(err, pebble.ErrNotFound) {
		cursor.anchor = nil
		return cursor, nil
	}
	if err != nil {
		return pebbleCompactionCursor{}, errors.WithStack(err)
	}
	return cursor, errors.WithStack(anchorCloser.Close())
}

func (f pebbleKeyFormat) stageCompactionCursor(batch *pebble.Batch, minTS uint64, position, anchor []byte) error {
	if len(position) > f.maxEncodedKeySize() {
		return errors.New("compaction cursor key exceeds encoded key size limit")
	}
	nextKey, _ := f.decode(position)
	anchorKey, _ := f.decode(anchor)
	if nextKey == nil || !bytes.Equal(nextKey, anchorKey) || f.isMeta(position) {
		anchor = nil
	}
	data := make([]byte, 0, compactionCursorHeaderSize+len(position)+len(anchor))
	data = binary.LittleEndian.AppendUint64(data, minTS)
	var size [8]byte
	binary.LittleEndian.PutUint64(size[:], lenAsUint64(len(position)))
	data = append(data, size[:4]...)
	data = append(data, position...)
	data = append(data, anchor...)
	return errors.WithStack(batch.Set(f.meta(metaPendingMinRetainedTSBytes), data, nil))
}
