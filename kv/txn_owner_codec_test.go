package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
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

func TestTxnOwnerCodecProperties(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		lock, meta := drawOwnerRecords(t)
		lockBytes, metaBytes := encodeTxnLock(lock), EncodeTxnMeta(meta)
		gotLock, err := decodeTxnLock(lockBytes)
		if err != nil || !bytes.Equal(encodeTxnLock(gotLock), lockBytes) || gotLock.Owner != lock.Owner {
			t.Fatalf("invalid lock round trip: %v", err)
		}
		gotMeta, err := DecodeTxnMeta(metaBytes)
		if err != nil || !bytes.Equal(EncodeTxnMeta(gotMeta), metaBytes) || gotMeta.Owner != meta.Owner {
			t.Fatalf("invalid metadata round trip: %v", err)
		}
		checkOwnerRecordLengths(t, lockBytes, metaBytes)
	})
}

func checkOwnerRecordLengths(t *rapid.T, lockBytes, metaBytes []byte) {
	for _, body := range [][]byte{lockBytes[:rapid.IntRange(0, len(lockBytes)-1).Draw(t, "lock cut")], append(bytes.Clone(lockBytes), 0)} {
		if _, err := decodeTxnLock(body); err == nil {
			t.Fatal("accepted invalid lock length")
		}
	}
	for _, body := range [][]byte{metaBytes[:rapid.IntRange(0, len(metaBytes)-1).Draw(t, "meta cut")], append(bytes.Clone(metaBytes), 0)} {
		if _, err := DecodeTxnMeta(body); err == nil {
			t.Fatal("accepted invalid metadata length")
		}
	}
}

func drawOwnerRecords(t *rapid.T) (txnLock, TxnMeta) {
	var owner txnOwner
	copy(owner[:], rapid.SliceOfN(rapid.Byte(), len(owner), len(owner)).Draw(t, "owner"))
	if owner == (txnOwner{}) {
		owner[0] = 1
	}
	primary := rapid.SliceOfN(rapid.Byte(), 1, 256).Draw(t, "primary")
	commit := rapid.Uint64Range(2, ^uint64(0)).Draw(t, "commit")
	meta := TxnMeta{PrimaryKey: primary, Owner: owner, CommitTS: commit}
	if rapid.Bool().Draw(t, "prepare") {
		meta.LockTTLms = rapid.Uint64Range(1, maxTxnLockTTLms).Draw(t, "ttl")
		meta.OwnerManifest = rapid.SliceOfN(rapid.Byte(), 1, 256).Draw(t, "manifest")
		if rapid.Bool().Draw(t, "evidence") {
			meta.PrepareCommitTS = commit
		}
	}
	lock := txnLock{PrimaryKey: primary, Owner: owner, IsPrimaryKey: rapid.Bool().Draw(t, "is primary"),
		StartTS: rapid.Uint64Range(1, commit-1).Draw(t, "start"), TTLExpireAt: rapid.Uint64().Draw(t, "expires"), CommitTS: meta.PrepareCommitTS}
	return lock, meta
}
