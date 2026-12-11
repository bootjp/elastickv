package kv

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestInternalRecordGCDefersDuringMVCCHistoryHold(t *testing.T) {
	ctx := t.Context()
	st := openTxnDecisionSweepStore(t, filepath.Join(t.TempDir(), "pebble"))
	_, err := distribution.NewCatalogStore(st).Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1}})
	require.NoError(t, err)
	redisStore, ok := st.(redisFenceGCStore)
	require.True(t, ok)
	require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		_, err := redisStore.StageRedisFenceGC(tx, store.RedisFenceGCBatch{})
		return err
	}))
	decision := txnCommitKey([]byte("held"), 10)
	fsm := seedTxnDecisionSweep(t, st, [][]byte{decision}, txnRollbackKey([]byte("rollback"), 10), txnCommitKey([]byte("fresh"), 50))
	marked := store.RedisFenceRetirement{Key: []byte("!redis|txn-wide-set|marked"), CommitTS: 30}
	legacy := store.RedisFenceRetirement{Key: []byte("!redis|txn-wide-set|legacy"), CommitTS: 30}
	require.NoError(t, st.PutAt(ctx, marked.Key, []byte(store.RedisFenceValue), marked.CommitTS, 0))
	require.NoError(t, st.PutAt(ctx, legacy.Key, nil, legacy.CommitTS, 0))
	retainer, ok := st.(store.MVCCHistoryRetainer)
	require.True(t, ok)
	_, err = retainer.ApplyMVCCHistoryHold(ctx, 3, store.MVCCHistoryHold{
		Source:             store.MigrationCaptureIdentity{JobID: 9, SourceGroupID: 1, Generation: 1, Index: 2, Lineage: [32]byte{1}},
		ConfigurationIndex: 1, PrepareIndex: 3,
	}, store.MVCCHistoryPrepare)
	require.NoError(t, err)

	legacyBatch := store.LegacyRedisFenceBatch{
		PlanID: [32]byte{1}, Digest: [32]byte{2}, End: 1,
		CaptureAppliedIndex: 2, CaptureThrough: 30, RetainedThrough: 30,
		ProtectionIndex: 3, EligibleMask: 1, Candidates: []store.RedisFenceRetirement{legacy},
	}
	legacyWire, err := marshalRedisFenceGC(store.RedisFenceGCBatch{ConfigurationIndex: 1, Legacy: &legacyBatch})
	require.NoError(t, err)
	markedWire, err := marshalRedisFenceGC(store.RedisFenceGCBatch{
		ConfigurationIndex: 1, ExpectedSequence: 1, Candidates: []store.RedisFenceRetirement{marked},
	})
	require.NoError(t, err)
	sweep, err := json.Marshal(txnDecisionGCCommand{
		Phase: txnDecisionGCSweep, Floor: 40, Groups: []uint64{1}, ConfigurationIndex: 1,
		Evidence:   []txnDecisionGCEvidence{{Group: 1, Index: 2}},
		Candidates: []store.InternalRecordTombstone{{Key: decision, CommitTS: 30}},
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		index uint64
		wire  []byte
		key   []byte
		want  error
	}{
		{"legacy Redis fence", 4, legacyWire, legacy.Key, ErrRedisFenceGCUnsafe},
		{"marked Redis fence", 5, markedWire, marked.Key, ErrRedisFenceGCUnsafe},
		{"transaction decision", 6, prependByte(raftEncodeTxnDecisionGC, sweep), decision, errTxnDecisionGCPending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsm.SetApplyIndex(tc.index)
			response := fsm.Apply(tc.wire)
			_, halt := response.(interface{ HaltApply() error })
			require.False(t, halt, "apply halted: %v", response)
			verdict, ok := response.(error)
			require.True(t, ok, "expected an ordinary apply error, got %T", response)
			require.ErrorIs(t, verdict, store.ErrMVCCHistoryHeld)
			require.True(t, errors.Is(verdict, tc.want), "wrong classification: %+v", verdict)
			_, err := st.GetAt(t.Context(), tc.key, 60)
			require.NoError(t, err)
		})
	}
}
