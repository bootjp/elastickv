package store

import (
	"crypto/sha256"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4AttemptReceiptPreflight(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		st := openTestMemComparableStore(t, format)
		ctx := t.Context()
		for _, sibling := range []string{"!txn|meta|attempt", "!txn|meta|attempt}"} {
			require.NoError(t, st.PutAt(ctx, []byte(sibling), []byte("neighbor"), 1, 0))
		}
		require.NoError(t, st.CheckV4AttemptReceipts(ctx))
		digest := sha256.Sum256([]byte("outside-child"))
		key := append([]byte("!txn|meta|attempt|"), digest[:]...)
		require.NoError(t, st.PutAt(ctx, key, []byte("receipt"), 2, 0))
		require.ErrorIs(t, st.CheckV4AttemptReceipts(ctx), ErrUnmappedAttemptReceipt)
		require.NoError(t, st.DeleteAt(ctx, key, 3))
		require.ErrorIs(t, st.CheckV4AttemptReceipts(ctx), ErrUnmappedAttemptReceipt)
	}
}

func TestV4RejectUnmappedAttemptReceipt(t *testing.T) {
	const timestamp = 10
	key := sha256.Sum256([]byte("z-list"))
	receipt := append([]byte("!txn|meta|attempt|"), key[:]...)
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
	require.False(t, stage.validSkippedPosition(&v4.Cursor{RawKey: receipt, OriginalTS: timestamp}, MigrationV4SkipUnspecified))
	owned, _, err := p.selectedRoutes([]byte("!txn|meta|z-list"), timestamp)
	require.NoError(t, err)
	require.True(t, owned)
}
