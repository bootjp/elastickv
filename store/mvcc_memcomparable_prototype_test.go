//go:build mvcc_memcomparable_prototype

package store

// This experiment uses scratch Pebble databases. It is outside the server's
// open and restore paths. See docs/design/2026_12_11_proposed_memcomparable_mvcc_keys.md.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/cockroachdb/pebble/v2"
)

type prototypeKeyFormat string

const (
	prototypeLegacy prototypeKeyFormat = "legacy"
	prototypeTiKV   prototypeKeyFormat = "tikv"
	prototypeEscape prototypeKeyFormat = "escape"

	prototypeMetadataTag byte = 0
	prototypeDataTag     byte = 1
	prototypeGroupSize        = 8
)

func (format prototypeKeyFormat) version(dst, key []byte, ts uint64) []byte {
	if format == prototypeLegacy {
		dst = slices.Grow(dst[:0], encodedKeyLen(key))
		return binary.BigEndian.AppendUint64(append(dst, key...), ^ts)
	}
	return binary.BigEndian.AppendUint64(format.prefix(dst, key), ^ts)
}

// Both candidate formats have the same namespace byte and timestamp suffix.
// The segment in between follows TiKV or ElasticKV's DynamoDB key encoding.
func (format prototypeKeyFormat) prefix(dst, key []byte) []byte {
	dst = append(dst[:0], prototypeDataTag)
	if format == prototypeEscape {
		return memcomparable.AppendSegment(dst, key)
	}

	for len(key) >= prototypeGroupSize {
		dst = append(dst, key[:prototypeGroupSize]...)
		dst = append(dst, 0xff)
		key = key[prototypeGroupSize:]
	}
	var tail [prototypeGroupSize]byte
	copy(tail[:], key)
	dst = append(dst, tail[:]...)
	return append(dst, 0xff-byte(prototypeGroupSize-len(key)))
}

// version keys have an explicit timestamp width. Checking exact exhaustion
// catches a malformed segment even when it contains a valid end marker.
func (format prototypeKeyFormat) decode(dst, raw []byte) ([]byte, uint64, bool) {
	if len(raw) < timestampSize {
		return nil, 0, false
	}
	if format == prototypeLegacy {
		key, ts := decodeKeyView(raw)
		return append(dst[:0], key...), ts, true
	}
	if len(raw) == timestampSize || raw[0] != prototypeDataTag {
		return nil, 0, false
	}
	suffix := len(raw) - timestampSize
	ts := ^binary.BigEndian.Uint64(raw[suffix:])
	dst = dst[:0]
	raw = raw[1:suffix]
	if format == prototypeEscape {
		key, rest, ok := memcomparable.ConsumeSegment(dst, raw)
		if !ok || len(rest) != 0 {
			return nil, 0, false
		}
		return key, ts, true
	}

	for len(raw) >= prototypeGroupSize+1 {
		group := raw[:prototypeGroupSize]
		pad := 0xff - int(raw[prototypeGroupSize])
		raw = raw[prototypeGroupSize+1:]
		if pad == 0 {
			dst = append(dst, group...)
			continue
		}
		if pad > prototypeGroupSize || len(raw) != 0 {
			return nil, 0, false
		}
		for _, b := range group[prototypeGroupSize-pad:] {
			if b != 0 {
				return nil, 0, false
			}
		}
		return append(dst, group[:prototypeGroupSize-pad]...), ts, true
	}
	return nil, 0, false
}

func TestMemComparablePrototypeOrdering(t *testing.T) {
	keys := [][]byte{nil, {0}, {0, 0}, {0, 0xff}, {1}, {0xff}, {0xff, 0xff},
		[]byte("a"), []byte("a\xff"), []byte("abcdefg"), []byte("abcdefgh"), []byte("abcdefgh\x00"),
		[]byte("abcdefghijklmnop"), bytes.Repeat([]byte{0xff}, 64)}
	slices.SortFunc(keys, bytes.Compare)
	for _, format := range []prototypeKeyFormat{prototypeTiKV, prototypeEscape} {
		t.Run(string(format), func(t *testing.T) {
			var previous []byte
			for _, key := range keys {
				for _, ts := range []uint64{math.MaxUint64, 256, 1, 0} {
					raw := format.version(nil, key, ts)
					got, gotTS, ok := format.decode(nil, raw)
					if !ok || !bytes.Equal(key, got) || gotTS != ts {
						t.Fatalf("round trip: %x at %d -> %x at %d", key, ts, got, gotTS)
					}
					if previous != nil && bytes.Compare(previous, raw) >= 0 {
						t.Fatalf("out of order: %x >= %x", previous, raw)
					}
					previous = raw
				}
			}
			if _, _, ok := format.decode(nil, format.version(nil, []byte("a"), 1)[:10]); ok {
				t.Fatal("accepted truncated key")
			}
			malformed := binary.BigEndian.AppendUint64(append(format.prefix(nil, []byte("a")), 'b'), ^uint64(1))
			if _, _, ok := format.decode(nil, malformed); ok {
				t.Fatal("accepted trailing bytes in key segment")
			}
		})
	}
	// The v1 layout interposes a different logical key between two versions.
	key := []byte("a")
	between := encodeKey([]byte("a\xff"), 3<<62)
	if bytes.Compare(encodeKey(key, 1<<56), between) >= 0 || bytes.Compare(between, encodeKey(key, 1)) >= 0 {
		t.Fatal("legacy fixture does not interleave")
	}
}

func TestMemComparablePrototypeSeek(t *testing.T) {
	for _, format := range []prototypeKeyFormat{prototypeTiKV, prototypeEscape} {
		t.Run(string(format), func(t *testing.T) {
			db, err := pebble.Open(t.TempDir(), prototypeOptions(format))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			// The two versions of a interleave with a\xff in v1. In v2,
			// a logical prefix range must still include both extensions.
			keys := [][]byte{[]byte("a"), []byte("a\x00"), []byte("a\xff"), []byte("b")}
			for _, key := range keys {
				for _, ts := range []uint64{1, 3 << 62} {
					physical := format.version(nil, key, ts)
					if err := db.Set(physical, encodeValue(key, false, 0, 0), pebble.NoSync); err != nil {
						t.Fatal(err)
					}
				}
			}
			iter, err := db.NewIter(&pebble.IterOptions{
				LowerBound: format.prefix(nil, []byte("a")),
				UpperBound: format.prefix(nil, keyUpperBound([]byte("a"))),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer iter.Close()
			if n, err := prototypeCountHeads(format, iter, nil); n != 3 || err != nil {
				t.Fatalf("prefix scan: %d rows, %v", n, err)
			}
			for _, key := range keys[:3] {
				if ok, err := prototypePoint(format, iter, key, 2, nil); !ok || err != nil {
					t.Fatalf("point read %x: %v, %v", key, ok, err)
				}
				if got, ts, ok := format.decode(nil, iter.Key()); !ok || !bytes.Equal(got, key) || ts != 1 {
					t.Fatalf("point read %x returned %x at %d", key, got, ts)
				}
			}
			for i := 2; i > 0; i-- {
				if !iter.SeekLT(format.prefix(nil, keys[i])) {
					t.Fatalf("reverse seek before %x: %v", keys[i], iter.Error())
				}
				if got, _, ok := format.decode(nil, iter.Key()); !ok || !bytes.Equal(got, keys[i-1]) {
					t.Fatalf("reverse seek before %x returned %x", keys[i], got)
				}
			}
		})
	}
}

func prototypePoint(format prototypeKeyFormat, iter *pebble.Iterator, key []byte, asOf uint64, scratch []byte) (bool, error) {
	probe := format.version(scratch, key, asOf)
	if !iter.SeekGE(probe) {
		return false, iter.Error()
	}
	if format == prototypeLegacy {
		for iter.Valid() {
			raw := iter.Key()
			logical, _ := decodeKeyView(raw)
			if bytes.Equal(logical, key) {
				_, err := iter.ValueAndErr()
				return err == nil, err
			}
			if !bytes.HasPrefix(raw, key) {
				break
			}
			iter.Next()
		}
		return false, iter.Error()
	}
	raw := iter.Key()
	if len(raw) < timestampSize || !bytes.Equal(raw[:len(raw)-timestampSize], probe[:len(probe)-timestampSize]) {
		return false, nil
	}
	_, err := iter.ValueAndErr()
	return err == nil, err
}

type prototypeFixture struct {
	name string
	key  func(int) []byte
}

var prototypeFixtures = []prototypeFixture{
	{"ascii", func(i int) []byte {
		return fmt.Appendf(nil, "panorama:item:%08x", i)
	}},
	{"binary", func(i int) []byte {
		// A binary composite key with three embedded zero bytes.
		return append(fmt.Appendf(nil, "!dynamo|item:%08x", i), 0, 1, 0, 0xff, 0)
	}},
	{"zero64", func(i int) []byte {
		key := make([]byte, 64)
		copy(key, fmt.Appendf(nil, "%08x", i))
		return key
	}},
}

const (
	prototypeKeyCount = 1024
	prototypeVersions = 32
	prototypeBatch    = 64
)

func prototypeRecordValue(i, version int) []byte {
	var body [48]byte
	binary.LittleEndian.PutUint64(body[:], uint64(i))
	binary.LittleEndian.PutUint64(body[8:], uint64(version))
	return encodeValue(body[:], false, 0, 0)
}

func prototypeBenchmarkKeys(fixture prototypeFixture) [][]byte {
	keys := make([][]byte, prototypeKeyCount)
	for i := range keys {
		keys[i] = fixture.key(i)
	}
	return keys
}

func prototypeSeedBenchmark(b *testing.B, db *pebble.DB, format prototypeKeyFormat, keys [][]byte) {
	b.Helper()
	batch := db.NewBatch()
	defer batch.Close()
	var scratch []byte
	for i, key := range keys {
		for version := 1; version <= prototypeVersions; version++ {
			scratch = format.version(scratch, key, uint64(version))
			if err := batch.Set(scratch, prototypeRecordValue(i, version), nil); err != nil {
				b.Fatal(err)
			}
		}
		if batch.Count() >= 1024 {
			if err := batch.Commit(pebble.NoSync); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		b.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkMemComparablePrototype(b *testing.B) {
	for _, fixture := range prototypeFixtures {
		keys := prototypeBenchmarkKeys(fixture)
		for _, format := range []prototypeKeyFormat{prototypeLegacy, prototypeTiKV, prototypeEscape} {
			b.Run(fixture.name+"/"+string(format), func(b *testing.B) {
				for _, mode := range []string{"point", "scan", "put"} {
					b.Run(mode, func(b *testing.B) {
						dir := b.TempDir()
						db, err := pebble.Open(dir, prototypeOptions(format))
						if err != nil {
							b.Fatal(err)
						}
						defer db.Close()
						if mode == "put" {
							prototypeBenchmarkWrite(b, db, format, keys)
							return
						}
						prototypeSeedBenchmark(b, db, format, keys)
						iter, err := db.NewIter(nil)
						if err != nil {
							b.Fatal(err)
						}
						defer iter.Close()
						if mode == "point" {
							prototypeBenchmarkPoints(b, db, format, iter, keys)
							return
						}
						prototypeBenchmarkScan(b, format, iter)
					})
				}
			})
		}
	}
}

func prototypeBenchmarkPoints(b *testing.B, db *pebble.DB, format prototypeKeyFormat, iter *pebble.Iterator, keys [][]byte) {
	scratch := make([]byte, 0, 2*len(keys[0])+12)
	for _, key := range keys {
		if ok, err := prototypePoint(format, iter, key, 16, scratch); !ok || err != nil {
			b.Fatalf("warm point read: %v, %v", ok, err)
		}
	}
	var keyBytes int
	for _, key := range keys {
		keyBytes += len(format.version(scratch, key, 1))
	}
	var sstBytes int64
	for _, level := range db.Metrics().Levels {
		sstBytes += level.TablesSize
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ok, err := prototypePoint(format, iter, keys[(i*313)%len(keys)], 16, scratch); !ok || err != nil {
			b.Fatalf("point read: %v, %v", ok, err)
		}
	}
	b.ReportMetric(float64(keyBytes)/float64(len(keys)), "key-B/record")
	b.ReportMetric(float64(sstBytes), "SST-B")
}

func prototypeBenchmarkScan(b *testing.B, format prototypeKeyFormat, iter *pebble.Iterator) {
	upper := make([]byte, 0, 150)
	if n, err := prototypeCountHeads(format, iter, upper); n != prototypeKeyCount || err != nil {
		b.Fatalf("warm scan: %d, %v", n, err)
	}
	b.ResetTimer()
	for range b.N {
		if n, err := prototypeCountHeads(format, iter, upper); n != prototypeKeyCount || err != nil {
			b.Fatalf("scan: %d, %v", n, err)
		}
	}
}

func prototypeCountHeads(format prototypeKeyFormat, iter *pebble.Iterator, upper []byte) (int, error) {
	n := 0
	var last []byte
	for valid := iter.First(); valid; {
		raw := iter.Key()
		if format == prototypeLegacy {
			logical, _ := decodeKeyView(raw)
			// The fixture has equal-length keys within each run, so v1
			// can also seek past a contiguous group. This is not a
			// general v1 scan for prefix-related variable-length keys.
			last = append(last[:0], logical...)
			upper = format.version(upper, last, 0)
			upper = append(upper, 0)
		} else {
			upper = append(upper[:0], raw[:len(raw)-timestampSize]...)
			upper = incrementPrefix(upper)
		}
		if _, err := iter.ValueAndErr(); err != nil {
			return 0, err
		}
		n++
		valid = iter.SeekGE(upper)
	}
	return n, iter.Error()
}

func prototypeBenchmarkWrite(b *testing.B, db *pebble.DB, format prototypeKeyFormat, keys [][]byte) {
	const valueSize = 48
	scratch := make([]byte, 0, 2*len(keys[0])+12)
	value := encodeValue(make([]byte, valueSize), false, 0, 0)
	batch := db.NewBatch()
	defer batch.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range prototypeBatch {
			offset := i*prototypeBatch + j
			key := keys[(offset*313)%len(keys)]
			scratch = format.version(scratch, key, uint64(offset/len(keys)+1))
			if err := batch.Set(scratch, value, nil); err != nil {
				b.Fatal(err)
			}
		}
		if err := batch.Commit(pebble.NoSync); err != nil {
			b.Fatal(err)
		}
		batch.Reset()
	}
	b.ReportMetric(prototypeBatch, "records/op")
}
