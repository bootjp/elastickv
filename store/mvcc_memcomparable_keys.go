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

const pebbleMemComparableKeys pebbleKeyFormat = 0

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

func normalizedMVCCKey(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty v2 physical key")
	}
	switch raw[0] {
	case mvccV2Metadata:
		if isPebbleMetaKey(raw[1:]) {
			return bytes.Clone(raw[1:]), nil
		}
	case mvccV2Version:
		key, tail, ok := memcomparable.ConsumeSegment(nil, raw[1:])
		if ok && len(tail) == timestampSize {
			key = append(key, tail...)
			if !isPebbleMetaKey(key) {
				return key, nil
			}
		}
	}
	return nil, errors.New("invalid v2 physical key")
}

func (f pebbleKeyFormat) meta(raw []byte) []byte {
	return append([]byte{mvccV2Metadata}, raw...)
}

func (f pebbleKeyFormat) isMeta(raw []byte) bool {
	return len(raw) > 0 && raw[0] == mvccV2Metadata
}

func (f pebbleKeyFormat) rawMetadata(raw []byte) []byte {
	if f.isMeta(raw) {
		return raw[1:]
	}
	return raw
}

func (f pebbleKeyFormat) point(key []byte, ts uint64) []byte {
	return encodeMVCCV2Key(nil, key, ts)
}

func (f pebbleKeyFormat) pointBounds(key []byte, ts uint64) (seek, end []byte) {
	seek = f.point(key, ts)
	// The encoded segment ends just before the timestamp. Incrementing
	// its terminator gives the exclusive bound for exactly this user key.
	end = bytes.Clone(seek[:len(seek)-timestampSize])
	end[len(end)-1]++
	return seek, end
}

func (f pebbleKeyFormat) matchesPointKey(raw, key, seek []byte) bool {
	if len(seek) != 0 {
		return len(raw) == len(seek) &&
			bytes.Equal(raw[:len(raw)-timestampSize], seek[:len(seek)-timestampSize])
	}
	userKey, _ := f.decode(raw)
	return bytes.Equal(userKey, key)
}

func (f pebbleKeyFormat) appendPoint(dst, key []byte, ts uint64) []byte {
	return encodeMVCCV2Key(dst[:0], key, ts)
}

// versionStart sorts before every version of key, including a version at
// MaxUint64.
func (f pebbleKeyFormat) versionStart(key []byte) []byte {
	return memcomparable.AppendSegment([]byte{mvccV2Version}, key)
}

func (f pebbleKeyFormat) versionEnd(key []byte) []byte {
	return f.appendVersionEnd(nil, key)
}

func (f pebbleKeyFormat) prefixStart(prefix []byte) []byte {
	return memcomparable.AppendPrefix([]byte{mvccV2Version}, prefix)
}

func (f pebbleKeyFormat) appendVersionEnd(dst, key []byte) []byte {
	dst = memcomparable.AppendSegment(append(dst[:0], mvccV2Version), key)
	// The segment ends in 00 01. Incrementing the last byte keeps all
	// versions in the half-open interval without touching extensions.
	dst[len(dst)-1]++
	return dst
}

func (f pebbleKeyFormat) decode(raw []byte) ([]byte, uint64) {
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
	// Preserve the logical Raft verdict for reserved keys.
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
	return mvccV2Comparer
}

func (f pebbleKeyFormat) maxEncodedKeySize() int {
	return 2*maxSnapshotStoredKeySize + 3 + timestampSize
}

// validatePebbleV2Format checks the durable declaration. The caller opens
// Pebble with the declared comparer to validate that both agree.
func validatePebbleV2Format(dir string) error {
	if _, err := atomicdir.Lstat(filepath.Join(dir, mvccV2FormatFile)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.WithStack(errors.Newf("MVCC v2 required at %q (v1 or missing format marker); run scripts/mvcc-offline.sh help on a stopped copy", dir))
		}
		return errors.WithStack(err)
	}
	record, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	if record.Format != mvccV2ComparerName {
		return errors.New("unrecognized MVCC format record")
	}
	return nil
}

// OfflineMVCCComparer validates the durable format before an offline bootstrap
// reader opens a pre-existing database. Give the caller its own comparer copy.
func OfflineMVCCComparer(dir string) (*pebble.Comparer, error) {
	if err := validatePebbleV2Format(dir); err != nil {
		return nil, err
	}
	comparer := *mvccV2Comparer
	return &comparer, nil
}

// OfflineMVCCMetadataKey maps an offline control record to its Pebble key.
func OfflineMVCCMetadataKey(key []byte) []byte { return pebbleMemComparableKeys.meta(key) }
