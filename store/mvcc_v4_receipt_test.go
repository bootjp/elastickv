package store

import (
	"bytes"
	"crypto/sha256"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4RejectUnmappedAttemptReceipt(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"!txn|meta|attempt|", "!txn|meta|ddb-item|"} {
		t.Run(prefix, func(t *testing.T) { checkUnmappedAttemptReceipt(t, prefix) })
	}
}

func TestV4SelectsMappedItemReceiptByPrimary(t *testing.T) {
	t.Parallel()
	receipt := DynamoItemReceiptKey([]byte("!ddb|item|table|1|item"))
	projection := &v4AliasProjection{
		start: []byte("!txn|meta|"), end: PrefixScanEnd([]byte("!txn|meta|")), cut: 10,
		selectKey: func(key []byte) (bool, error) {
			require.Equal(t, receipt, key)
			return false, nil
		},
	}
	owned, _, err := projection.selectedRoutes(receipt, 10)
	require.NoError(t, err)
	require.False(t, owned)
	projection.selectKey = func(key []byte) (bool, error) { return bytes.Equal(receipt, key), nil }
	owned, _, err = projection.selectedRoutes(receipt, 10)
	require.NoError(t, err)
	require.True(t, owned)
	stage := &v4Staging{v4AliasProjection: projection}
	included, err := stage.includesLiveScanKey(receipt)
	require.NoError(t, err)
	require.False(t, included, "live scans exclude receipt metadata")
	receipt[len(receipt)-1] ^= 1
	_, _, err = projection.selectedRoutes(receipt, 10)
	require.ErrorIs(t, err, ErrMigrationOwnership)
}

func atLimitDynamoItemReceipt() ([]byte, []byte) {
	primary := bytes.Repeat([]byte{'k'}, maxSnapshotKeySize)
	copy(primary, "!ddb|item|table|1|")
	return primary, DynamoItemReceiptKey(primary)
}

func TestV4TransferAcceptsMaximumSizeItemReceipt(t *testing.T) {
	t.Parallel()
	primary, receipt := atLimitDynamoItemReceipt()
	require.Len(t, receipt, len(primary)+dynamoItemReceiptKeyEnvelope)
	transfer := &MigrationV4Transfer{job: &v4Staging{v4AliasProjection: &v4AliasProjection{}}}
	event := &v4.Event{RawKey: receipt, OriginalTS: 10, Kind: v4.Value, Payload: []byte("receipt")}
	key, body, err := transfer.rowRecord(event)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(key, transfer.generationKey('o')))
	record, err := decodeGenerationRow(body, receipt, true, event.OriginalTS)
	require.NoError(t, err)
	require.Equal(t, event.Payload, record.Value)

	event.RawKey = bytes.Repeat([]byte{'x'}, len(receipt))
	_, _, err = transfer.rowRecord(event)
	require.ErrorIs(t, err, errV4Stream)
}

func checkUnmappedAttemptReceipt(t *testing.T, prefix string) {
	t.Helper()
	const timestamp = 10
	key := sha256.Sum256([]byte("z-list"))
	receipt := append([]byte(prefix), key[:]...)
	p := &v4AliasProjection{
		start: []byte("!txn|meta|"), end: PrefixScanEnd([]byte("!txn|meta|")),
		cut: timestamp, routeStart: []byte("z"), routeEnd: []byte("{"),
		selectKey: func(k []byte) (bool, error) {
			require.Equal(t, []byte("!txn|meta|z-list"), k)
			return true, nil
		},
	}
	_, _, err := p.selectedRoutes(receipt, timestamp)
	require.ErrorIs(t, err, ErrMigrationOwnership)
	require.False(t, p.acceptsEvent(&v4.Event{RawKey: receipt, OriginalTS: timestamp, Kind: v4Value}))
	stage := &v4Staging{v4AliasProjection: p}
	included, err := stage.includesLiveScanKey(receipt)
	require.NoError(t, err)
	require.False(t, included)
	require.False(t, stage.validSkippedPosition(&v4.Cursor{RawKey: receipt, OriginalTS: timestamp}, MigrationV4SkipUnspecified))
	owned, _, err := p.selectedRoutes([]byte("!txn|meta|z-list"), timestamp)
	require.NoError(t, err)
	require.True(t, owned)
}
