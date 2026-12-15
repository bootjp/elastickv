package store

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRouteScopedRecordBindsRestoredCut(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	require.NoError(t, publishDrainInventory(t, s, inventory))
	logical, found, err := s.ReadMVCCActivation(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	entry := logical
	entry.Index = 21
	entry.Term++
	entry.EntryDigest[0]++
	record := RouteActivationRecord{Entry: entry, Logical: logical, Attempt: attempt}
	encoded, err := record.MarshalBinary()
	require.NoError(t, err)
	decoded, err := DecodeRouteActivationRecord(encoded)
	require.NoError(t, err)
	require.Equal(t, record, decoded)
	for i := range encoded {
		_, err = DecodeRouteActivationRecord(encoded[:i])
		require.Error(t, err)
		damaged := bytes.Clone(encoded)
		damaged[i] ^= 1
		_, err = DecodeRouteActivationRecord(damaged)
		require.Error(t, err)
	}
	require.NoError(t, decoded.VerifyCut(logical, inventory, 21))
	require.Error(t, decoded.VerifyCut(logical, inventory, 20))
	later := decoded
	later.Entry.Index++
	require.Error(t, later.VerifyCut(logical, inventory, later.Entry.Index))
	require.False(t, routeSnapshotCompatible(later, decoded, decoded.Entry.Index))
	require.True(t, routeSnapshotCompatible(later, RouteActivationRecord{}, decoded.Entry.Index))
	require.False(t, routeSnapshotCompatible(decoded, RouteActivationRecord{}, decoded.Entry.Index))
	require.True(t, routeSnapshotCompatible(decoded, decoded, decoded.Entry.Index))
	other := logical
	other.EntryDigest[0]++
	require.Error(t, decoded.VerifyCut(other, inventory, 21))
	inventory.CatalogIndex++
	require.Error(t, decoded.VerifyCut(logical, inventory, 21))
	record.Entry.Group++
	_, err = record.MarshalBinary()
	require.Error(t, err)
}
