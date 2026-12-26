package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/stretchr/testify/require"
)

func TestTxnOwnerLockCodec(t *testing.T) {
	t.Parallel()
	for _, evidence := range []uint64{0, 30} {
		old := txnLock{PrimaryKey: []byte("p"), IsPrimaryKey: true, StartTS: 10, CommitTS: evidence, TTLExpireAt: 44}
		legacy := encodeTxnLock(old)
		lock := old
		lock.Owner = txnrecord.Owner{23}
		data := encodeTxnLock(lock)
		require.Len(t, data, len(legacy)+len(lock.Owner))
		require.Equal(t, byte(2), data[0])
		got, err := decodeTxnLock(data)
		require.NoError(t, err)
		require.Equal(t, lock, got)
		for i := range data {
			_, err = decodeTxnLock(data[:i])
			require.Error(t, err)
		}
		_, err = decodeTxnLock(append(bytes.Clone(data), 1))
		require.Error(t, err)
		clear(data[len(legacy):])
		_, err = decodeTxnLock(data)
		require.Error(t, err)
	}
}

func TestTxnOwnerMeta(t *testing.T) {
	t.Parallel()
	owner := txnrecord.Owner{4}
	for _, evidence := range []uint64{0, 35} {
		for _, manifest := range [][]byte{nil, bytes.Repeat([]byte{7}, 64)} {
			input := TxnMeta{PrimaryKey: []byte("x"), CommitTS: 35, PrepareCommitTS: evidence, Owner: owner, OwnerManifest: manifest}
			data := EncodeTxnMeta(input)
			require.Equal(t, byte(6), data[0])
			got, err := DecodeTxnMeta(data)
			require.NoError(t, err)
			require.Equal(t, input, got)
			for i := range data {
				_, err = DecodeTxnMeta(data[:i])
				require.Error(t, err)
			}
			_, err = DecodeTxnMeta(append(data, 1))
			require.Error(t, err)
			input.AttemptID = make([]byte, txnAttemptIDSize)
			require.Nil(t, EncodeTxnMeta(input))
		}
	}
}
