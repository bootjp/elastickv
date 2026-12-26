package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrationDrainAfterOnlineCleanup(t *testing.T) {
	for _, layout := range []struct {
		name   string
		format pebbleKeyFormat
	}{
		{"legacy", pebbleMemComparableKeys},
		{"memcomparable", pebbleMemComparableKeys},
	} {
		t.Run(layout.name, func(t *testing.T) {
			source, srcInventory := newDrainInventoryFixture(t, layout.format)
			target, dstInventory := newDrainInventoryFixture(t, layout.format)
			session := startOnlineCaptureTest(t, source)
			job := session.Identity.JobID
			require.NoError(t, target.ApplyRaftEntry(t.Context(), 10, func(ctx context.Context) error {
				return PrepareOnlineMigrationTarget(ctx, target, session, 3, func([]byte) bool { return true })
			}))
			captureOnlineTestWrite(t, source, 11, 20, "n", "new")
			frame, err := source.ReadRaftControlMetadata(t.Context(), onlineMigrationKey("frame", job, 1))
			require.NoError(t, err)
			_, err = target.ImportVersionsRaft(t.Context(), ImportVersionsOptions{
				JobID: job, AppliedIndex: 11, BracketID: OnlineMigrationBracketID, BatchSeq: 1,
				Cursor:         binary.BigEndian.AppendUint64(nil, 1),
				Versions:       []MVCCVersion{{Key: []byte("staged/n"), Value: []byte("new"), CommitTS: 20}},
				OnlineSequence: 1, OnlineDigest: sha256.Sum256(frame), OnlineSourceIdentity: session.Identity, OnlineSourceIndex: 11,
			})
			require.NoError(t, err)

			for _, side := range []struct {
				kind      string
				store     *pebbleStore
				inventory MigrationDrainInventory
			}{
				{"frame", source, srcInventory},
				{"receipt", target, dstInventory},
			} {
				t.Run(side.kind, func(t *testing.T) {
					s := side.store
					key := onlineMigrationKey(side.kind, job, 1)
					value, err := s.ReadRaftControlMetadata(t.Context(), key)
					require.NoError(t, err)
					require.NoError(t, s.ClearMigrationState(t.Context(), job, 12))
					_, err = s.ReadRaftControlMetadata(t.Context(), key)
					require.ErrorIs(t, err, ErrKeyNotFound)
					inventory := side.inventory
					inventory.Jobs = []MigrationDrainJob{completeDrainJob(job)}
					require.NoError(t, publishDrainInventory(t, s, inventory))
					require.NoError(t, checkDrainInventory(t, s, 21))

					// Recreate the residue left by the old cleanup alongside the closed manifest.
					require.NoError(t, s.ApplyRaftEntry(t.Context(), 22, func(ctx context.Context) error {
						return s.StageRaftControlMetadata(ctx, key, value)
					}))
					inventory.Index = 23
					require.NoError(t, publishDrainInventory(t, s, inventory))
					require.ErrorIs(t, checkDrainInventory(t, s, 24), ErrMVCCHistoryNotDrained)
				})
			}
		})
	}
}

func TestMemoryStoreCannotAttestOnlineMigrationDrain(t *testing.T) {
	s := NewMVCCStore()
	require.False(t, OnlineMigrationSupported(s))
	_, canAttest := s.(MigrationDrainInventoryStore)
	require.False(t, canAttest)
}
