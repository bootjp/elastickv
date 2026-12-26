package adapter

import (
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRequestReadBackendScope(t *testing.T) {
	st := store.NewMVCCStore()
	other := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	t.Cleanup(func() { require.NoError(t, other.Close()) })
	_, _, _, err := requestReadSnapshot(t.Context(), nil, 7)
	require.ErrorIs(t, err, kv.ErrReadSnapshotScope)
	request, snap, closeRead, err := requestReadSnapshot(t.Context(), st, 7)
	require.NoError(t, err)
	defer closeRead()
	require.Equal(t, uint64(7), snap.Timestamp())
	_, _, _, err = requestReadSnapshot(request.Context(), other, 7)
	require.ErrorIs(t, err, kv.ErrReadSnapshotScope)
	_, _, _, err = requestReadSnapshot(request.Context(), st, 8)
	require.ErrorIs(t, err, kv.ErrReadSnapshotUnissued)
}
