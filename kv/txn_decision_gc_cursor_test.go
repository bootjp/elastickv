package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type txnDecisionSweepTestStore interface {
	store.MVCCStore
	txnDecisionGCFSMStore
	txnDecisionGCWorkerStore
	store.MVCCActivationStore
}

func TestTxnDecisionGCSweepResumesAcrossMVCCFormats(t *testing.T) {
	for _, tc := range []struct {
		name              string
		oldV2, atRollback bool
	}{
		{name: "v1 commit position"},
		{name: "v2 commit position", oldV2: true},
		{name: "v1 rollback boundary", atRollback: true},
		{name: "v2 rollback boundary", oldV2: true, atRollback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			legacyPath := filepath.Join(dir, "fsm.db")
			legacy, err := store.NewPebbleStore(legacyPath)
			require.NoError(t, err)
			v1, ok := legacy.(txnDecisionSweepTestStore)
			require.True(t, ok)
			short := txnCommitKey([]byte("prefix"), 10)
			extension := txnCommitKey(append(bytes.Clone(short[len(txnCommitPrefix):]), 0), 11)
			nextExtension := txnCommitKey(append(bytes.Clone(short[len(txnCommitPrefix):]), 1), 12)
			rollback := txnRollbackKey([]byte("rolled-back"), 10)
			fresh := txnCommitKey([]byte("fresh"), 50)
			commits := [][]byte{short, extension, nextExtension}
			fsm := seedTxnDecisionSweep(t, v1, commits, rollback, fresh)
			cmd := legacyTxnDecisionSweepCommand(t, v1, commits, tc.oldV2, tc.atRollback)
			applyTxnDecisionSweep(t, fsm, 3, cmd)
			require.NoError(t, v1.Close())

			migration, err := store.PrepareMemComparableMigration(ctx, dir, store.MemComparableMigrationCut{
				AppliedIndex: 3, RaftDigest: strings.Repeat("1", 64),
			})
			require.NoError(t, err)
			v1 = openTxnDecisionSweepStore(t, legacyPath)
			v2 := openTxnDecisionSweepStore(t, migration.Path)
			fsmV1 := newKVFSMWithHLC(v1, nil, WithRouteHistory(nil, 1))
			fsmV2 := newKVFSMWithHLC(v2, nil, WithRouteHistory(nil, 1))
			require.NoError(t, fsmV1.reloadMigrationConfiguration(ctx))
			require.NoError(t, fsmV2.reloadMigrationConfiguration(ctx))
			for _, replica := range []txnDecisionSweepTestStore{v1, v2} {
				state, err := replica.TxnDecisionGCState(ctx)
				require.NoError(t, err)
				require.Equal(t, cmd.NextCursor, state.Cursor)
				require.Equal(t, uint64(40), state.RetiredThrough())
			}

			finishTxnDecisionSweep(t, v1, v2, fsmV1, fsmV2, cmd, rollback, tc.atRollback)
			for _, replica := range []txnDecisionSweepTestStore{v1, v2} {
				state, err := replica.TxnDecisionGCState(ctx)
				require.NoError(t, err)
				require.True(t, state.Done)
				require.Equal(t, uint64(40), state.RetiredThrough())
				for _, key := range append(commits, rollback) {
					_, err := replica.GetAt(ctx, key, 40)
					require.ErrorIs(t, err, store.ErrTxnDecisionRetired)
				}
				value, err := replica.GetAt(ctx, fresh, math.MaxUint64)
				require.NoError(t, err)
				require.Equal(t, encodeTxnCommitRecord(60), value)
			}
		})
	}
}

func legacyTxnDecisionSweepCommand(t *testing.T, st txnDecisionSweepTestStore, commits [][]byte, oldV2, atRollback bool) txnDecisionGCCommand {
	t.Helper()
	cmd := txnDecisionGCCommand{
		Phase: txnDecisionGCSweep, Floor: 40, Groups: []uint64{1}, ConfigurationIndex: 1,
		Evidence: []txnDecisionGCEvidence{{Group: 1, Index: 2}},
	}
	const v2VersionPrefix = 0x01
	if atRollback {
		cmd.NextCursor = txnRollbackPrefixBytes
		if oldV2 {
			cmd.NextCursor = memcomparable.AppendPrefix([]byte{v2VersionPrefix}, txnRollbackPrefixBytes)
		}
		for _, key := range commits {
			cmd.Candidates = append(cmd.Candidates, store.InternalRecordTombstone{Key: key, CommitTS: 30})
		}
		return cmd
	}
	// V1 sorts both extensions ahead of the short key. Seeking to the
	// next extension in v2 would skip the short key, which is still live.
	first, second := commits[1], commits[2]
	raw := bytes.Clone(second)
	if oldV2 {
		first, second = commits[0], commits[1]
		raw = memcomparable.AppendSegment([]byte{v2VersionPrefix}, second)
	}
	cmd.NextCursor = binary.BigEndian.AppendUint64(raw, ^uint64(30))
	cmd.Candidates = append(seedTxnDecisionSweepPages(t, st), store.InternalRecordTombstone{Key: first, CommitTS: 30})
	return cmd
}

func finishTxnDecisionSweep(t *testing.T, v1, v2 txnDecisionSweepTestStore, fsmV1, fsmV2 *kvFSM, cmd txnDecisionGCCommand, rollback []byte, rollbackOnly bool) {
	t.Helper()
	ctx := t.Context()
	for index := uint64(4); index <= 8; index++ {
		state, err := v2.TxnDecisionGCState(ctx)
		require.NoError(t, err)
		if state.Done {
			break
		}
		pageV2, err := v2.PlanTxnDecisionGC(ctx, state.Cursor, state.Floor, false)
		require.NoError(t, err)
		pageV1, err := v1.PlanTxnDecisionGC(ctx, state.Cursor, state.Floor, false)
		require.NoError(t, err)
		require.Equal(t, pageV2, pageV1)
		if rollbackOnly {
			require.Equal(t, []store.InternalRecordTombstone{{Key: rollback, CommitTS: 30}}, pageV2.Candidates)
			require.Empty(t, pageV2.Cursor)
		}
		page := pageV2
		if index%2 != 0 {
			page = pageV1
		}
		cmd.ExpectedCursor, cmd.NextCursor, cmd.Candidates = state.Cursor, page.Cursor, page.Candidates
		applyTxnDecisionSweep(t, fsmV1, index, cmd)
		applyTxnDecisionSweep(t, fsmV2, index, cmd)
		s1, err := v1.TxnDecisionGCState(ctx)
		require.NoError(t, err)
		s2, err := v2.TxnDecisionGCState(ctx)
		require.NoError(t, err)
		require.Equal(t, s1, s2)
		if index == 4 {
			restoreTxnDecisionSweepSnapshot(t, v2, v1)
		}
	}
}

func seedTxnDecisionSweep(t *testing.T, st txnDecisionSweepTestStore, commits [][]byte, rollback, fresh []byte) *kvFSM {
	t.Helper()
	ctx := t.Context()
	fsm := newKVFSMWithHLC(st, nil, WithRouteHistory(nil, 1))
	require.NoError(t, fsm.RecordAppliedConfiguration(1))
	for _, key := range commits {
		require.NoError(t, st.PutAt(ctx, key, encodeTxnCommitRecord(30), 30, 0))
	}
	require.NoError(t, st.PutAt(ctx, rollback, []byte{1}, 30, 0))
	require.NoError(t, st.PutAt(ctx, fresh, encodeTxnCommitRecord(60), 60, 0))
	require.NoError(t, st.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		require.NoError(t, st.StageMVCCActivation(tx, store.MVCCActivation{
			Group: 1, Index: 2, Term: 1, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1},
		}))
		return st.StageTxnDecisionGCState(tx, store.TxnDecisionGCState{
			Groups: []uint64{1}, Floor: 40, DrainedIndex: 1, RetiredIndex: 2,
		})
	}))
	return fsm
}

func seedTxnDecisionSweepPages(t *testing.T, st txnDecisionSweepTestStore) []store.InternalRecordTombstone {
	t.Helper()
	var earlier []store.InternalRecordTombstone
	for i := range store.MaxTxnDecisionGCKeys - 1 {
		key := txnCommitKey(fmt.Appendf(nil, "a%03d", i), 10)
		require.NoError(t, st.PutAt(t.Context(), key, encodeTxnCommitRecord(30), 30, 0))
		earlier = append(earlier, store.InternalRecordTombstone{Key: key, CommitTS: 30})
	}
	for i := range store.MaxTxnDecisionGCKeys {
		key := txnCommitKey(fmt.Appendf(nil, "z%03d", i), 10)
		require.NoError(t, st.PutAt(t.Context(), key, encodeTxnCommitRecord(30), 30, 0))
	}
	return earlier
}

func openTxnDecisionSweepStore(t *testing.T, path string) txnDecisionSweepTestStore {
	t.Helper()
	st, err := store.OpenRecoveredRaftPebbleStore(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	sweeper, ok := st.(txnDecisionSweepTestStore)
	require.True(t, ok)
	return sweeper
}

func applyTxnDecisionSweep(t *testing.T, fsm *kvFSM, index uint64, cmd txnDecisionGCCommand) {
	t.Helper()
	raw, err := json.Marshal(cmd)
	require.NoError(t, err)
	fsm.SetApplyIndex(index)
	require.Nil(t, fsm.Apply(prependByte(raftEncodeTxnDecisionGC, raw)))
}

func restoreTxnDecisionSweepSnapshot(t *testing.T, source, target txnDecisionSweepTestStore) {
	t.Helper()
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.NoError(t, target.Restore(&raw))
}
