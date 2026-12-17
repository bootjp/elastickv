package store

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestV4DrainedPrepareRequiresConfirmation(t *testing.T) {
	for _, confirmed := range []bool{true, false} {
		f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
		p, e := f.seedHistory(t, v4SourceRole, 5, true, confirmed)
		p.DrainedBracketID = 42
		e.Fence = p.v4ParticipantFence
		f.putEvidence(t, 9, e)
		p.ConfirmationIndex = 8
		_, err := applyV4ParticipantPrepare(t.Context(), f, 10, p)
		require.Error(t, err)
		p.ConfirmationIndex = 7
		_, err = applyV4ParticipantPrepare(t.Context(), f, 10, p)
		if confirmed {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, errV4ParticipantEvidence)
		}
	}
}

func TestV4HoldConfirmation(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	p, _ := f.seedLayout(t, v4SourceRole, 5, true)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	state, present, err := db.readMVCCHistoryHold()
	require.NoError(t, err)
	require.True(t, present)
	require.Nil(t, state.Confirmation)
	h := p.Hold
	_, err = db.ApplyMVCCHistoryHold(ctx, 9, h, MVCCHistoryRelease)
	require.NoError(t, err)
	h.PrepareIndex, h.Floor = 10, 0
	_, err = db.ApplyMVCCHistoryHold(ctx, 10, h, MVCCHistoryPrepare)
	require.NoError(t, err)
	h.Floor = 6
	other := p.Roster
	other[0] ^= 1
	_, err = db.ConfirmV4HistoryHold(ctx, 11, h, p.Activation, other)
	require.Error(t, err)
	got, marks, present, err := db.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Zero(t, got.Floor)
	require.Equal(t, p.Hold.Floor, marks.Committed)
	_, err = db.ConfirmV4HistoryHold(ctx, 11, h, p.Activation, p.Roster)
	require.NoError(t, err)
	dst := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	require.NoError(t, dst.Restore(bytes.NewReader(participantImage(t, f))))
	reopened, ok := dst.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	next, found, err := reopened.readMVCCHistoryHold()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, h, next.Hold)
	require.Equal(t, &v4HoldConfirmation{Index: 11, Activation: p.Activation, Roster: p.Roster}, next.Confirmation)
	require.False(t, next.validConfirmation(10))
	require.False(t, next.sameConfirmation(state))
}
