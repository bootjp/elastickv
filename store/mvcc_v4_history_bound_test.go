package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV4HistorySkipsLocalBlobVersionsWithoutLosingLegacyPoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
	}{{"legacy", pebbleLegacyKeys}, {"memcomparable", pebbleMemComparableKeys}} {
		t.Run(tc.name, func(t *testing.T) {
			keys := tc.keys
			s := openTestMemComparableStore(t, keys)
			prefix := []byte(s3keys.ChunkBlobPrefix)
			point := bytes.Clone(prefix[:len(prefix)-1])
			// In the legacy encoding the timestamp suffix starts with the
			// final byte of the blob prefix. The point physically sorts
			// between the two blob keys below.
			at := ^binary.BigEndian.Uint64([]byte("|0000001"))
			batch := s.db.NewBatch()
			defer batch.Close()
			value := encodeValue([]byte("value"), false, 0, 0)
			for _, key := range [][]byte{point, []byte("z")} {
				require.NoError(t, batch.Set(keys.point(key, at), value, nil))
			}
			var first, last [32]byte
			last[3] = 2
			for _, hash := range [][32]byte{first, last} {
				key := s3keys.ChunkBlobKey(hash)
				for version := uint64(1); version <= 256; version++ {
					require.NoError(t, batch.Set(keys.point(key, version), value, nil))
				}
			}
			require.NoError(t, batch.Commit(pebble.NoSync))

			var got [][]byte
			lookups := 160
			bounds := historyPlanBounds{maxRows: 2, maxBytes: 1024, cut: at, lookups: &lookups, skipPeerLocalBlobs: true}
			done, err := s.walkHistoryVersions(t.Context(), nil, nil, nil, &bounds, func(v MVCCVersion) (bool, bool, error) {
				got = append(got, v.Key)
				return false, false, nil
			})
			require.NoError(t, err)
			require.True(t, done)
			require.Equal(t, [][]byte{point, []byte("z")}, got)
		})
	}
}

func TestV4LegacyJobReservationReopensWithoutAllowanceRecord(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	brackets := []V4BracketCapacity{{Bracket: 1, MaxPages: 2, Control: V4ControlCapacity{Records: 4, Bytes: 512}}}
	terminal := V4ControlCapacity{Records: 3, Bytes: 1024}
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return ReplayV4LegacyJobCapacity(tx, s, 1, [32]byte{1}, brackets, terminal)
	}))
	_, err := readV4Metadata(ctx, s, v4JobAllowanceKey(1))
	require.ErrorIs(t, err, ErrKeyNotFound)
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	dst := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, dst.Restore(&raw))
	require.NoError(t, CheckV4JobCapacity(ctx, dst, 1, [32]byte{1}, brackets, terminal))
}
