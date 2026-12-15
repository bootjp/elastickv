package store

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type pebbleKeyFormat uint8

const (
	pebbleLegacyKeys pebbleKeyFormat = iota
	pebbleMemComparableKeys
)

const (
	mvccV2ComparerName = "elastickv.mvcc.memcomparable.v2"
	mvccV2Metadata     = 0x00
	mvccV2Version      = 0x01
	// One namespace byte and the two-byte escaped-segment terminator.
	mvccV2EncodingOverhead = 3
)

var mvccV2Comparer = func() *pebble.Comparer {
	c := *pebble.DefaultComparer
	c.Name = mvccV2ComparerName
	return &c
}()

func encodeMVCCV2Key(dst, key []byte, ts uint64) []byte {
	dst = slices.Grow(dst, len(key)+bytes.Count(key, []byte{0})+mvccV2EncodingOverhead+timestampSize)
	dst = memcomparable.AppendSegment(append(dst, mvccV2Version), key)
	return binary.BigEndian.AppendUint64(dst, ^ts)
}

func legacyKeyFromMVCCV2(dst, raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty v2 physical key")
	}
	switch raw[0] {
	case mvccV2Metadata:
		if isPebbleMetaKey(raw[1:]) {
			return append(dst, raw[1:]...), nil
		}
	case mvccV2Version:
		key, tail, ok := memcomparable.ConsumeSegment(dst, raw[1:])
		if ok && len(tail) == timestampSize {
			key = append(key, tail...)
			if !isPebbleMetaKey(key[len(dst):]) {
				return key, nil
			}
		}
	}
	return nil, errors.New("invalid v2 physical key")
}

func (f pebbleKeyFormat) meta(raw []byte) []byte {
	if f == pebbleMemComparableKeys {
		return append([]byte{mvccV2Metadata}, raw...)
	}
	return raw
}

func (f pebbleKeyFormat) isMeta(raw []byte) bool {
	if f == pebbleMemComparableKeys {
		return len(raw) > 0 && raw[0] == mvccV2Metadata
	}
	return isPebbleMetaKey(raw)
}

func (f pebbleKeyFormat) rawMetadata(raw []byte) []byte {
	if f == pebbleMemComparableKeys && f.isMeta(raw) {
		return raw[1:]
	}
	return raw
}

func (f pebbleKeyFormat) point(key []byte, ts uint64) []byte {
	if f == pebbleMemComparableKeys {
		return encodeMVCCV2Key(nil, key, ts)
	}
	return encodeKey(key, ts)
}

func (f pebbleKeyFormat) pointBounds(key []byte, ts uint64) (seek, end []byte) {
	seek = f.point(key, ts)
	if f == pebbleMemComparableKeys {
		// The encoded segment ends just before the timestamp. Incrementing
		// its terminator gives the exclusive bound for exactly this user key.
		end = bytes.Clone(seek[:len(seek)-timestampSize])
		end[len(end)-1]++
		return seek, end
	}
	return seek, f.versionEnd(key)
}

func (f pebbleKeyFormat) matchesPointKey(raw, key, seek []byte) bool {
	if f == pebbleMemComparableKeys && len(seek) != 0 {
		return len(raw) == len(seek) &&
			bytes.Equal(raw[:len(raw)-timestampSize], seek[:len(seek)-timestampSize])
	}
	userKey, _ := f.decode(raw)
	return bytes.Equal(userKey, key)
}

func (f pebbleKeyFormat) appendPoint(dst, key []byte, ts uint64) []byte {
	if f == pebbleMemComparableKeys {
		return encodeMVCCV2Key(dst[:0], key, ts)
	}
	return appendEncodedKey(dst, key, ts)
}

// versionStart sorts before every version of key, including a version at
// MaxUint64. The v1 equivalent is only an exact-key seek starting point.
func (f pebbleKeyFormat) versionStart(key []byte) []byte {
	if f == pebbleMemComparableKeys {
		return memcomparable.AppendSegment([]byte{mvccV2Version}, key)
	}
	return f.point(key, ^uint64(0))
}

func (f pebbleKeyFormat) versionEnd(key []byte) []byte {
	return f.appendVersionEnd(nil, key)
}

func (f pebbleKeyFormat) prefixStart(prefix []byte) []byte {
	if f == pebbleMemComparableKeys {
		return memcomparable.AppendPrefix([]byte{mvccV2Version}, prefix)
	}
	return prefix
}

func (f pebbleKeyFormat) appendVersionEnd(dst, key []byte) []byte {
	if f == pebbleMemComparableKeys {
		dst = memcomparable.AppendSegment(append(dst[:0], mvccV2Version), key)
		// The segment ends in 00 01. Incrementing the last byte keeps all
		// versions in the half-open interval without touching extensions.
		dst[len(dst)-1]++
		return dst
	}
	return appendKeyUpperBound(dst, key)
}

func (f pebbleKeyFormat) decode(raw []byte) ([]byte, uint64) {
	if f == pebbleLegacyKeys {
		return decodeKeyView(raw)
	}
	if len(raw) <= timestampSize || raw[0] != mvccV2Version {
		return nil, 0
	}
	// A present empty user key must stay distinct from an invalid physical key.
	key, suffix, ok := memcomparable.ConsumeSegment(make([]byte, 0), raw[1:])
	if !ok || len(suffix) != timestampSize {
		return nil, 0
	}
	return key, ^binary.BigEndian.Uint64(suffix)
}

func (f pebbleKeyFormat) encodeVersion(key []byte, ts uint64) ([]byte, error) {
	// Keep the same reserved logical keys and v1 collision rules in a mixed
	// group so a physical encoding change cannot alter the apply verdict.
	if f == pebbleLegacyKeys {
		return encodePebbleUserVersionKey(key, ts)
	}
	if err := validateOrdinaryControlKey(key); err != nil {
		return nil, err
	}
	if isPebbleMetaKey(encodeKey(key, ts)) {
		return nil, errors.WithStack(errMVCCMetadataKeyCollision)
	}
	return f.point(key, ts), nil
}

func (f pebbleKeyFormat) exactVersion(raw, key []byte) (uint64, bool) {
	userKey, ts := f.decode(raw)
	return ts, userKey != nil && bytes.Equal(userKey, key) && !f.isMeta(raw)
}

func (f pebbleKeyFormat) comparer() *pebble.Comparer {
	if f == pebbleMemComparableKeys {
		return mvccV2Comparer
	}
	return pebble.DefaultComparer
}

func (f pebbleKeyFormat) maxEncodedKeySize() int {
	if f == pebbleMemComparableKeys {
		return 2*maxSnapshotStoredKeySize + 3 + timestampSize
	}
	return maxPebbleEncodedKeySize
}

// detectPebbleKeyFormat checks the durable declaration. The caller opens
// Pebble with the declared comparer to validate that both agree.
func detectPebbleKeyFormat(dir string) (pebbleKeyFormat, error) {
	if _, err := atomicdir.Lstat(filepath.Join(dir, mvccV2FormatFile)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return pebbleLegacyKeys, nil
		}
		return 0, errors.WithStack(err)
	}
	record, err := readMigrationFormat(dir)
	if err != nil {
		return 0, err
	}
	if record.Format != mvccV2ComparerName {
		return 0, errors.New("unrecognized MVCC format record")
	}
	return pebbleMemComparableKeys, nil
}
