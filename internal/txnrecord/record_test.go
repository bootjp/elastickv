package txnrecord

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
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
