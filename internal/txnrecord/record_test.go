package txnrecord

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestDecision(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{false, true} {
		legacy := []byte{1}
		var want uint64
		if commit {
			want = 34
			legacy = binary.BigEndian.AppendUint64(legacy, want)
		}
		for _, owner := range []Owner{{}, {1, 2, 3}} {
			encoded := WithOwner(bytes.Clone(legacy), owner)
			ts, got, ok := Decision(encoded, commit)
			require.True(t, ok)
			require.Equal(t, want, ts)
			require.Equal(t, owner, got)
			if owner == (Owner{}) {
				require.Equal(t, legacy, encoded)
			} else {
				require.Equal(t, byte(2), encoded[0])
				require.Equal(t, owner[:], encoded[len(legacy):])
			}
			for i := range encoded {
				_, _, ok = Decision(encoded[:i], commit)
				require.False(t, ok)
			}
			_, _, ok = Decision(append(encoded, 0), commit)
			require.False(t, ok)
		}
		bad := append(bytes.Clone(legacy), make([]byte, len(Owner{}))...)
		bad[0] = 2
		_, _, ok := Decision(bad, commit)
		require.False(t, ok)
	}
}

func TestDecisionProperties(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		var owner Owner
		copy(owner[:], rapid.SliceOfN(rapid.Byte(), len(owner), len(owner)).Draw(t, "owner"))
		commit := rapid.Bool().Draw(t, "commit")
		var ts uint64
		body := []byte{legacy}
		if commit {
			ts = rapid.Uint64Range(1, ^uint64(0)).Draw(t, "timestamp")
			body = binary.BigEndian.AppendUint64(body, ts)
		}
		data := WithOwner(body, owner)
		got, received, ok := Decision(data, commit)
		if !ok || got != ts || received != owner {
			t.Fatal("decision did not preserve owner and timestamp")
		}
		if _, _, ok := Decision(data, !commit); ok {
			t.Fatal("decision accepted under the opposite key")
		}
		cut := rapid.IntRange(0, len(data)-1).Draw(t, "cut")
		for _, invalid := range [][]byte{data[:cut], append(bytes.Clone(data), 0)} {
			if _, _, ok := Decision(invalid, commit); ok {
				t.Fatal("accepted invalid decision length")
			}
		}
	})
}
