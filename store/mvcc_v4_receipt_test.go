package store

import (
	"crypto/sha256"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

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
