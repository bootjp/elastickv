package store

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCActivationCodecProperty(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		configuration := rapid.Uint64Range(1, math.MaxUint64-1).Draw(t, "configuration index")
		activation := MVCCActivation{
			Group: rapid.Uint64().Draw(t, "group"), ConfigurationIndex: configuration,
			Index: rapid.Uint64Range(configuration+1, math.MaxUint64).Draw(t, "activation index"),
			Term:  rapid.Uint64Range(1, math.MaxUint64).Draw(t, "term"),
		}
		copy(activation.Lineage[:], rapid.SliceOfN(rapid.Byte(), len(activation.Lineage), len(activation.Lineage)).Draw(t, "lineage"))
		copy(activation.EntryDigest[:], rapid.SliceOfN(rapid.Byte(), len(activation.EntryDigest), len(activation.EntryDigest)).Draw(t, "entry digest"))
		activation.Lineage[0] |= 1
		activation.EntryDigest[0] |= 1
		encoded := activation.encode()
		decoded, err := decodeMVCCActivation(encoded)
		require.NoError(t, err)
		require.Equal(t, activation, decoded)
		require.Equal(t, encoded, decoded.encode())

		cut := rapid.IntRange(0, len(encoded)-1).Draw(t, "truncation")
		_, err = decodeMVCCActivation(encoded[:cut])
		require.ErrorContains(t, err, "invalid MVCC activation record")
		_, err = decodeMVCCActivation(append([]byte{0}, encoded[1:]...))
		require.ErrorContains(t, err, "invalid MVCC activation record")
		_, err = decodeMVCCActivation(append(encoded, 0))
		require.ErrorContains(t, err, "invalid MVCC activation record")

		activation.Index = configuration
		_, err = decodeMVCCActivation(activation.encode())
		require.ErrorContains(t, err, "incomplete MVCC activation provenance")
	})
}
