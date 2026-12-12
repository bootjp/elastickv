package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

type migrationHistoryRetirementStore struct {
	cleanupFailureStore
	store.MVCCHistoryRetainer
	holdReadErr error
}

func (s *migrationHistoryRetirementStore) ReadMVCCHistoryHold(context.Context) (store.MVCCHistoryHold, store.MVCCHistoryWatermarks, bool, error) {
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{JobID: 7}}
	return hold, store.MVCCHistoryWatermarks{}, s.holdReadErr == nil, s.holdReadErr
}

func TestApplyMigrationRetirementChecksHistoryHold(t *testing.T) {
	retire, err := MarshalMigrationRetireCommand(7)
	require.NoError(t, err)
	for _, command := range []struct {
		name string
		data []byte
		mark error
	}{
		{"metadata cleanup", cleanupCommand(t, pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA), ErrMigrationCleanupApply},
		{"retirement", retire, ErrMigrationRetireApply},
	} {
		t.Run(command.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			backing := &migrationHistoryRetirementStore{cleanupFailureStore: cleanupFailureStore{
				MVCCStore: st, err: errors.New("cleanup unexpectedly reached the write"),
			}}
			fsm := &kvFSM{store: backing}
			t.Run("active hold", func(t *testing.T) {
				resp := fsm.Apply(command.data)
				require.NoError(t, haltApplyOf(resp))
				require.ErrorIs(t, testutil.RequireType[error](t, resp), store.ErrMVCCHistoryHeld)
			})
			t.Run("read failure", func(t *testing.T) {
				backing.holdReadErr = errors.New("could not read history hold")
				halt := haltApplyOf(fsm.Apply(command.data))
				require.ErrorIs(t, halt, backing.holdReadErr)
				require.True(t, errors.Is(halt, command.mark), "got %v", halt)
			})
			retired, err := testutil.RequireType[store.MigrationRetirementReader](t, st).MigrationRetired(t.Context(), 7)
			require.NoError(t, err)
			require.False(t, retired)
		})
	}
}
