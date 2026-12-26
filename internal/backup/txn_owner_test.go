package backup

import (
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/stretchr/testify/require"
)

func TestTxnOwnerAudit(t *testing.T) {
	t.Parallel()
	suffix := binary.BigEndian.AppendUint64([]byte("p"), 10)
	for _, owner := range []txnrecord.Owner{{}, {9}} {
		commit := txnrecord.WithOwner(binary.BigEndian.AppendUint64([]byte{1}, 11), owner)
		rollback := txnrecord.WithOwner([]byte{1}, owner)
		lock := make([]byte, 27)
		lock[0] = 1
		binary.BigEndian.PutUint64(lock[1:], 10)
		binary.BigEndian.PutUint64(lock[18:], 1)
		lock[26] = 'p'
		lock = txnrecord.WithOwner(lock, owner)
		for _, tc := range []struct {
			valid func([]byte, []byte) bool
			raw   []byte
		}{
			{validGCTransactionLock, lock}, {validGCCommitRecord, commit}, {validGCRollbackRecord, rollback},
		} {
			require.True(t, tc.valid(suffix, tc.raw))
			require.False(t, tc.valid(suffix, tc.raw[:len(tc.raw)-1]))
			require.False(t, tc.valid(suffix, append(tc.raw, 1)))
			if owner[0] != 0 {
				clear(tc.raw[len(tc.raw)-len(owner):])
				require.False(t, tc.valid(suffix, tc.raw))
			}
		}
	}
}
