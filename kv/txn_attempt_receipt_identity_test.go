package kv

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoAttemptReceiptsAreItemScoped(t *testing.T) {
	first := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|generation|item-a")...)
	second := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|generation|item-b")...)
	recreated := append(bytes.Clone(dynamoItemPrefixBytes), []byte("table|next-generation|item-a")...)
	require.Equal(t, normalizeRouteKey(first), normalizeRouteKey(second))
	require.NotEqual(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(second))
	require.NotEqual(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(recreated))
	require.Equal(t, txnAttemptReceiptKey(first), txnAttemptReceiptKey(bytes.Clone(first)))
}
