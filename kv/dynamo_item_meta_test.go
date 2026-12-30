package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestDynamoItemReceiptMetadataRoundTrip(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		id := rapid.SliceOfN(rapid.Byte(), 16, 16).Draw(t, "id")
		tail := rapid.SliceOfN(rapid.Byte(), 1, 128).Draw(t, "item")
		m := TxnMeta{PrimaryKey: memcomparable.AppendSegment([]byte(DynamoItemPrefix+"table|1|"), tail), CommitTS: rapid.Uint64Range(2, 1<<60).Draw(t, "commit"), AttemptID: id}
		m.PrevCommitTS = rapid.Uint64Range(0, m.CommitTS-1).Draw(t, "prev")
		v4 := EncodeTxnMeta(m)
		m.DynamoItemReceipt = true
		raw := EncodeTxnMeta(m)
		if v4[0] != 4 || raw[0] != 5 || !bytes.Equal(v4[1:], raw[1:]) {
			t.Fatal("incorrect receipt format")
		}
		got, err := DecodeTxnMeta(raw)
		if err != nil || !got.DynamoItemReceipt || !bytes.Equal(EncodeTxnMeta(got), raw) {
			t.Fatalf("round trip failed: %v", err)
		}
		if _, err = DecodeTxnMeta(raw[:len(raw)-1]); err == nil {
			t.Fatal("accepted a truncated receipt")
		}
	})
}

func TestDynamoItemInvalidMetadata(t *testing.T) {
	t.Parallel()
	for _, m := range []TxnMeta{
		{PrimaryKey: []byte("other"), AttemptID: []byte("original-attempt"), CommitTS: 10},
		{PrimaryKey: []byte(DynamoItemPrefix + "t|1|a\x00\x01"), AttemptID: []byte("bad"), CommitTS: 10},
		{PrimaryKey: []byte(DynamoItemPrefix + "t|1|a\x00\x01"), AttemptID: []byte("original-attempt")},
		{PrimaryKey: []byte(DynamoItemPrefix + "t|1|a\x00\x01"), AttemptID: []byte("original-attempt"), CommitTS: 10, LockTTLms: 1},
	} {
		m.DynamoItemReceipt = true
		require.Nil(t, EncodeTxnMeta(m))
		raw := encodeDynamoItemMeta(m)
		require.NotEmpty(t, raw)
		_, err := DecodeTxnMeta(raw)
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
	}
}
