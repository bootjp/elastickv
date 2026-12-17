package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestV11ControlSnapshotBeforePages(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", v4TargetRole)
	p, e := f.seedLayout(t, v4TargetRole, 5, true)
	before := participantImage(t, f)
	dst := openParticipantFixture(t, "pebble", t.TempDir(), v4TargetRole)
	require.NoError(t, dst.Restore(bytes.NewReader(before)))
	e.Capacity = v4ParticipantCapacity{} // shared control capacity is irrelevant
	f.putEvidence(t, 9, e)
	receipt, err := applyV4ParticipantPrepare(ctx, f, 10, p)
	require.NoError(t, err)
	image := participantImage(t, f)
	require.Equal(t, mvccSnapshotVersionV11, binary.LittleEndian.Uint32(image[len(mvccSnapshotMagic):]))
	wrong := bytes.Clone(image)
	binary.LittleEndian.PutUint32(wrong[len(mvccSnapshotMagic):], mvccSnapshotVersionV10)
	require.Error(t, dst.Restore(bytes.NewReader(wrong)))
	require.NoError(t, dst.Restore(bytes.NewReader(image)))
	actual, err := dst.ReadRaftControlMetadata(ctx, v4ParticipantKey(p.JobID))
	require.NoError(t, err)
	require.Equal(t, receipt, actual)
	ledger, err := dst.ReadRaftControlMetadata(ctx, []byte(v4ControlBudgetKey))
	require.NoError(t, err)
	require.Equal(t, v4CertifiedBudget|2, binary.BigEndian.Uint64(ledger))
	require.NoError(t, dst.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return dst.StageRaftControlMetadata(tx, []byte("other"), make([]byte, 8192))
	}))
	after, err := dst.ReadRaftControlMetadata(ctx, []byte(v4ControlBudgetKey))
	require.NoError(t, err)
	require.Equal(t, ledger, after)
	_, err = e.participantBudget(ctx, dst, 12, 11, v4ParticipantKey(p.JobID+1), receipt)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
}

func TestV11ControlIsolation(t *testing.T) {
	f := openParticipantFixture(t, "memory", "", v4TargetRole)
	p, _ := f.seedLayout(t, v4TargetRole, 5, true)
	st, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	require.ErrorIs(t, f.ApplyRaftEntry(t.Context(), 9, func(tx context.Context) error {
		_, err := v4AdmissionBudget(tx, st, true)
		return err
	}), ErrInvalidExportBudget)
	_, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
	require.NoError(t, err)
	require.ErrorIs(t, readV4ControlSection(bytes.NewReader(nil), mvccSnapshotVersionV11, st.raftControl, 9), errV4Stream)
	records := map[string][]byte{
		v4ControlBudgetKey:                bytes.Clone(st.raftControl[v4ControlBudgetKey]),
		string(v4ParticipantKey(p.JobID)): st.raftControl[string(v4ParticipantKey(p.JobID))],
	}
	require.NoError(t, validateV4ControlSection(records))
	records["unrelated"] = []byte{1}
	require.ErrorIs(t, validateV4ControlSection(records), errV4Stream)
	delete(records, "unrelated")
	binary.BigEndian.PutUint64(records[v4ControlBudgetKey][8:], 0)
	require.ErrorIs(t, validateV4ControlSection(records), ErrInvalidExportBudget)
}
