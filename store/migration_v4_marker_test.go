package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMemoryRestoredV11MarkerIsImmutable(t *testing.T) {
	ctx := t.Context()
	source := openParticipantFixture(t, "memory", "", v4TargetRole)
	source.seedLayout(t, v4TargetRole, 5, true)
	target := openParticipantFixture(t, "memory", "", v4TargetRole)
	require.NoError(t, target.Restore(bytes.NewReader(participantImage(t, source))))

	key := []byte(migrationMarker)
	original, err := target.ReadRaftControlMetadata(ctx, key)
	require.NoError(t, err)
	record, err := DecodeRouteActivationRecord(original)
	require.NoError(t, err)
	require.True(t, record.DedicatedControl)
	record.DedicatedControl = false
	v10, err := record.MarshalBinary()
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		value   []byte
		wantErr error
	}{
		{"v10", v10, ErrRaftControlScopeRequired},
		{"legacy", []byte{3}, ErrMigrationDrainEvidenceUnavailable},
		{"delete", nil, ErrMigrationDrainEvidenceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := target.ApplyRaftEntry(ctx, 9, func(tx context.Context) error {
				if tc.value == nil {
					return target.DeleteRaftControlMetadata(tx, key)
				}
				return target.StageRaftControlMetadata(tx, key, tc.value)
			})
			require.ErrorIs(t, err, tc.wantErr)
			got, err := target.ReadRaftControlMetadata(ctx, key)
			require.NoError(t, err)
			require.Equal(t, original, got)
			image := participantImage(t, target)
			require.Equal(t, mvccSnapshotVersionV11, binary.LittleEndian.Uint32(image[len(mvccSnapshotMagic):]))
		})
	}
}
