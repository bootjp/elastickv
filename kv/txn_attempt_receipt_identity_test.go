package kv

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoAttemptReceiptsPreserveLegacyKeyDuringRollingUpgrade(t *testing.T) {
	first := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|generation|item-a")...)
	second := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|generation|item-b")...)
	recreated := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|next-generation|item-a")...)
	require.Equal(t, normalizeRouteKey(first), normalizeRouteKey(second))
	legacyDigest := sha256.Sum256(normalizeRouteKey(first))
	require.Equal(t, append([]byte(txnAttemptPrefix), legacyDigest[:]...), txnAttemptReceiptKey(first))
	require.Equal(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(second))
	require.Equal(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(recreated))
	require.Equal(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(bytes.Clone(first)))
}
