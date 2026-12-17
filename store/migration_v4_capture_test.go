package store

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV11OwnerSnapshotValidatesPinnedLedger(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
		sst  bool
	}{
		{"legacy", pebbleLegacyKeys, false},
		{"mem-comparable", pebbleMemComparableKeys, false},
		{"sst", pebbleLegacyKeys, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, tc.keys)
			s.sstIngestSnapshots = tc.sst
			f := participantBackend(t, s, v4TargetRole)
			p, _ := f.seedLayout(t, v4TargetRole, 5, true)
			_, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
			require.NoError(t, err)

			key := s.keys.meta([]byte(RaftControlMetadataPrefix + v4ControlBudgetKey))
			ledger, err := s.ReadRaftControlMetadata(t.Context(), []byte(v4ControlBudgetKey))
			require.NoError(t, err)
			putLedger := func(value []byte) {
				t.Helper()
				require.NoError(t, s.db.Set(key, encodeValue(value, false, 0, encStateCleartext), pebble.Sync))
			}
			capture := func() Snapshot {
				t.Helper()
				snap, err := s.CaptureOwnerSnapshotAt(9)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, snap.Close()) })
				return snap
			}

			valid := capture()
			undercharged := bytes.Clone(ledger)
			binary.BigEndian.PutUint64(undercharged[v4SequenceBytes:], 0)
			putLedger(undercharged)
			invalid := capture()
			var output bytes.Buffer
			n, err := valid.WriteTo(&output)
			require.NoError(t, err)
			require.Positive(t, n)

			putLedger(ledger)
			output.Reset()
			n, err = invalid.WriteTo(&output)
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			require.Zero(t, n)
			require.Zero(t, output.Len())
		})
	}
}
