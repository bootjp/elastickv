package kv

import (
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestProtectedRedisFenceGCCommandScopeAndCanonicalEncoding(t *testing.T) {
	t.Parallel()
	cmd := ProtectedRedisFenceGCCommand{
		Witness: raftbootstrap.Witness{Group: 2, ConfigurationIndex: 3},
		Term:    4, RouteID: 5, JobID: 6,
		Batch: store.ProtectedRedisFenceGCBatch{
			Operation: [32]byte{7}, Scope: [32]byte{8}, WriteFloor: 9,
			Candidates: []store.RedisFenceRetirement{{Key: []byte("!redis|txn-wide-list|z"), CommitTS: 10}},
		},
	}
	raw, err := MarshalProtectedRedisFenceGC(cmd)
	require.NoError(t, err)
	decoded, err := decodeProtectedRedisFenceGC(raw)
	require.NoError(t, err)
	require.Equal(t, cmd, decoded)
	witness, matched, err := V4ParticipantPayloadScope(raw)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, cmd.Witness, witness)
	for _, invalid := range [][]byte{raw[:len(raw)-1], append(slices.Clone(raw), ' ')} {
		_, matched, err = V4ParticipantPayloadScope(invalid)
		require.True(t, matched)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	cmd.Witness.ConfigurationIndex = 0
	_, err = MarshalProtectedRedisFenceGC(cmd)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

func TestProtectedRedisFenceReclamationRejectsAnActiveReaderOrBackup(t *testing.T) {
	t.Parallel()
	tracker := NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	candidate := []store.RedisFenceRetirement{{CommitTS: 50}}
	read := tracker.Pin(50)
	_, err := lockProtectedFencePins(tracker, 2, candidate)
	require.ErrorIs(t, err, ErrRedisFenceGCUnsafe)
	read.Release()
	release, err := lockProtectedFencePins(tracker, 2, candidate)
	require.NoError(t, err)
	release()
}

func TestProtectedRedisFenceCollectionSurvivesRetirementDenial(t *testing.T) {
	t.Parallel()
	collected := false
	err := runProtectedRedisFencePhases(func() error { return ErrRedisFenceGCUnsafe }, func() error {
		collected = true
		return store.ErrMVCCHistoryHeld
	})
	require.True(t, collected)
	require.ErrorIs(t, err, ErrRedisFenceGCUnsafe)
	require.ErrorIs(t, err, store.ErrMVCCHistoryHeld)

	err = runProtectedRedisFencePhases(func() error { return store.ErrNotSupported }, func() error {
		t.Error("an infrastructure error must stop the maintenance step")
		return nil
	})
	require.ErrorIs(t, err, store.ErrNotSupported)
}
