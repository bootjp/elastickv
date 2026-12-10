package memcomparable_test

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"pgregory.net/rapid"
)

func binaryKey() *rapid.Generator[[]byte] {
	return rapid.SliceOfN(rapid.OneOf(rapid.Byte(), rapid.SampledFrom([]byte{0, 1, 0xff})), 0, 64)
}

func TestSegmentRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key := binaryKey().Draw(t, "key")
		next := binaryKey().Draw(t, "next")
		dst := binaryKey().Draw(t, "dst")
		encoded := memcomparable.AppendSegment(bytes.Clone(dst), key)
		if !bytes.HasPrefix(encoded, dst) {
			t.Fatalf("encoding lost destination prefix %x: %x", dst, encoded)
		}
		tail := memcomparable.AppendSegment(nil, next)
		decoded, rest, ok := memcomparable.ConsumeSegment(bytes.Clone(dst), append(encoded[len(dst):], tail...))
		if !ok || !bytes.Equal(decoded, append(bytes.Clone(dst), key...)) || !bytes.Equal(rest, tail) {
			t.Fatalf("decoding %x before %x into %x produced (%x, %x, %t)", key, next, dst, decoded, rest, ok)
		}
	})
}

func TestSegmentOrderAndPrefixes(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		shared := binaryKey().Draw(t, "shared")
		a := append(bytes.Clone(shared), binaryKey().Draw(t, "aSuffix")...)
		b := append(bytes.Clone(shared), binaryKey().Draw(t, "bSuffix")...)
		checkSegmentOrder(t, a, b)
		checkSegmentOrder(t, shared, a)

		for _, target := range [][]byte{a, b, binaryKey().Draw(t, "unrelated")} {
			prefix := memcomparable.AppendPrefix(nil, shared)
			if got, want := bytes.HasPrefix(memcomparable.AppendSegment(nil, target), prefix), bytes.HasPrefix(target, shared); got != want {
				t.Fatalf("encoded prefix match for %x in %x = %t, want %t", shared, target, got, want)
			}
		}
	})
}

func checkSegmentOrder(t *rapid.T, a, b []byte) {
	t.Helper()
	left := memcomparable.AppendSegment(nil, a)
	right := memcomparable.AppendSegment(nil, b)
	if got, want := bytes.Compare(left, right), bytes.Compare(a, b); got != want {
		t.Fatalf("encoded order for %x and %x = %d, want %d", a, b, got, want)
	}
	if !bytes.Equal(a, b) && (bytes.HasPrefix(left, right) || bytes.HasPrefix(right, left)) {
		t.Fatalf("distinct encodings share a complete segment: %x and %x", left, right)
	}
}

func TestSegmentRejectsTruncationAndInvalidEscapes(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key := binaryKey().Draw(t, "key")
		encoded := memcomparable.AppendSegment(nil, key)
		cut := rapid.IntRange(0, len(encoded)-1).Draw(t, "cut")
		if _, _, ok := memcomparable.ConsumeSegment(nil, encoded[:cut]); ok {
			t.Fatalf("accepted truncated segment %x", encoded[:cut])
		}
		invalid := rapid.ByteRange(2, 0xfe).Draw(t, "invalidEscape")
		encoded[len(encoded)-1] = invalid
		if _, _, ok := memcomparable.ConsumeSegment(nil, encoded); ok {
			t.Fatalf("accepted noncanonical segment %x", encoded)
		}
	})
}
