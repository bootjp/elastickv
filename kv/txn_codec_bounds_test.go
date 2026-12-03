package kv

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeTxnMetaTruncatedPrimaryAllocation(t *testing.T) {
	// TotalAlloc is process-wide. Keep these single-decode measurements serial.
	const declaredSize = 8 << 20
	const allocationLimit = 64 << 10
	for _, tc := range []struct {
		name   string
		header []byte
	}{
		{"V1", encodeTxnMetaV1(TxnMeta{})},
		{"V2", encodeTxnMetaV2(TxnMeta{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// With no optional fields or primary key, the length ends the header.
			binary.BigEndian.PutUint64(tc.header[len(tc.header)-uint64FieldSize:], declaredSize)
			wire := bytes.Clone(tc.header)
			wire = append(wire, 'k')

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := DecodeTxnMeta(wire)
			runtime.ReadMemStats(&after)

			require.EqualError(t, err, "txn meta: primary key truncated")
			allocated := after.TotalAlloc - before.TotalAlloc
			t.Logf("%d-byte input, %d bytes allocated", len(wire), allocated)
			require.Less(t, allocated, uint64(allocationLimit))
		})
	}
}

func TestReadTxnSizedBytesBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    uint64
		want []byte
		left int
		err  error
	}{
		{"zero", 0, nil, 2, nil},
		{"prefix", 1, []byte("b"), 1, nil},
		{"exact", 2, []byte("bc"), 0, nil},
		{"past remaining", 3, nil, 2, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := bytes.NewReader([]byte("abc"))
			_, err := r.ReadByte()
			require.NoError(t, err)
			got, err := readTxnSizedBytes(r, tc.n)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.left, r.Len())
		})
	}
}

func TestReadTxnFieldBoundsErrors(t *testing.T) {
	const truncated = "txn intent: value truncated"
	for _, input := range [][]byte{nil, {'v'}} {
		got, err := readTxnField(bytes.NewReader(input), 2, truncated)
		require.Nil(t, got)
		require.EqualError(t, err, truncated)
	}
	got, err := readTxnField(bytes.NewReader(nil), math.MaxUint64, truncated)
	require.Nil(t, got)
	require.EqualError(t, err, truncated+": field size 18446744073709551615 overflows int")
}
