package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestV4WholeJobCapacitySurvivesReplayAndSnapshot(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	brackets := []V4BracketCapacity{
		{Bracket: 1, MaxPages: 3, Control: V4ControlCapacity{Records: 4, Bytes: 160}},
		{Bracket: 9, MaxPages: 2, Control: V4ControlCapacity{Records: 8, Bytes: 512}},
	}
	terminal := V4ControlCapacity{Records: 2, Bytes: 256}
	plan := [32]byte{7}

	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		if err := stageV4Metadata(tx, s, []byte("migration-v4/prior"), []byte("retained")); err != nil {
			return err
		}
		return s.StageRaftControlMetadata(tx, []byte("unrelated"), make([]byte, 1<<16))
	}))
	require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, 1, plan, brackets, terminal)
	}))
	isolated, found, err := readV4IsolatedBudget(ctx, s)
	require.NoError(t, err)
	require.True(t, found)
	baseline := newV4ControlBudget()
	require.EqualValues(t, 20, baseline.records-isolated.records)
	require.Less(t, baseline.remainingBytes-isolated.remainingBytes, int64(2048))

	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
		b, err := v4JobAdmissionBudget(tx, s, 1, 1, false, 0)
		if err != nil {
			return err
		}
		b.add(30, 200)
		return b.stage(tx, s)
	}), ErrInvalidExportBudget)
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 4, func(tx context.Context) error {
		_, err := v4JobAdmissionBudget(tx, s, 1, 2, false, 0)
		return err
	}), ErrMigrationOwnership)
	require.NoError(t, s.ApplyRaftEntry(ctx, 5, func(tx context.Context) error {
		pageKey := v4SourceExportKey(1, 1, 0)
		b, err := v4JobAdmissionBudget(tx, s, 1, 1, false, 0)
		if err != nil {
			return err
		}
		b.add(len(pageKey), 64)
		if err := b.stage(tx, s); err != nil {
			return err
		}
		return stageV4Metadata(tx, s, pageKey, make([]byte, 64))
	}))
	require.NoError(t, s.ApplyRaftEntry(ctx, 6, func(tx context.Context) error {
		if err := StageV4JobCapacity(tx, s, 1, plan, brackets, terminal); err != nil {
			return err
		}
		return StageParticipantDecision(tx, s, 1, []byte("terminal decision"))
	}))
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 7, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, 1, [32]byte{8}, brackets, terminal)
	}), ErrMigrationOwnership)
	originalBrackets, originalTerminal, err := ReadV4JobAllowances(ctx, s, 1, plan)
	require.NoError(t, err)
	require.Equal(t, brackets, originalBrackets)
	require.Equal(t, terminal, originalTerminal)
	_, _, err = ReadV4JobAllowances(ctx, s, 1, [32]byte{8})
	require.ErrorIs(t, err, ErrMigrationOwnership)
	assertV4CapacityRestored(t, s, isolated, brackets)
}

func assertV4CapacityRestored(t *testing.T, s *pebbleStore, isolated v4ControlBudget, brackets []V4BracketCapacity) {
	t.Helper()
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	dst := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, dst.Restore(&raw))
	ctx := t.Context()
	budget, found, err := readV4IsolatedBudget(ctx, dst)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, isolated, budget)
	used, err := readV4JobCapacity(ctx, dst, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 3, used.balance.Records)
	require.EqualValues(t, 3, used.maxPages)
	unused, err := readV4JobCapacity(ctx, dst, 1, 9)
	require.NoError(t, err)
	require.Equal(t, brackets[1].Control, unused.balance)
	terminal, err := readV4JobCapacity(ctx, dst, 1, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, terminal.balance.Records)
}

func TestV4WholeJobCapacityFailureLeavesNoReservation(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	plan := [32]byte{1}
	brackets := []V4BracketCapacity{
		{Bracket: 1, MaxPages: 1, Control: V4ControlCapacity{Records: 10, Bytes: 512}},
		{Bracket: 2, MaxPages: 1, Control: V4ControlCapacity{Records: 10, Bytes: newV4ControlBudget().remainingBytes}},
	}
	err := s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, 1, plan, brackets, V4ControlCapacity{Records: 2, Bytes: 256})
	})
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	_, found, err := readV4IsolatedBudget(ctx, s)
	require.NoError(t, err)
	require.False(t, found)
	for _, bracket := range []uint64{0, 1, 2} {
		_, err := readV4JobCapacity(ctx, s, 1, bracket)
		require.True(t, errors.Is(err, ErrKeyNotFound))
	}
}

func TestV4IsolatedQuotaRejectsOrphanedBalances(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	brackets := []V4BracketCapacity{
		{Bracket: 1, MaxPages: 1, Control: V4ControlCapacity{Records: 4, Bytes: 512}},
	}
	terminal := V4ControlCapacity{Records: 3, Bytes: 1024}
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, 1, [32]byte{1}, brackets, terminal)
	}))
	remove := func(tx context.Context, key []byte) error {
		return s.DeleteRaftControlMetadata(context.WithValue(tx, v4MetadataScope{}, true), key)
	}
	require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return remove(tx, v4JobBudgetKey(1, 0))
	}))
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
		_, err := v4JobAdmissionBudget(tx, s, 1, 1, true, 0)
		return err
	}), ErrInvalidExportBudget)
	require.NoError(t, s.ApplyRaftEntry(ctx, 4, func(tx context.Context) error {
		return remove(tx, []byte(v4IsolatedBudgetKey))
	}))
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 5, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, 2, [32]byte{2}, brackets, terminal)
	}), ErrInvalidExportBudget)
}

func TestV4IsolatedQuotaRejectsInconsistentSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		increase  int64
		decrease  int64
		bumpPages bool
		spendBoth bool
		want      error
	}{
		{name: "uncharged record", want: ErrInvalidExportBudget},
		{name: "unchanged total with inflated pages", bumpPages: true, want: errV4StoredCapacity},
		{name: "unchanged total with redistributed bytes", increase: 1, decrease: 1, want: errV4StoredCapacity},
		{name: "recreated spent credit", increase: 1, decrease: 1, spendBoth: true, want: errV4StoredCapacity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, pebbleMemComparableKeys)
			ctx := t.Context()
			require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
				return StageV4JobCapacity(tx, s, 1, [32]byte{1}, []V4BracketCapacity{
					{Bracket: 1, MaxPages: 2, Control: V4ControlCapacity{Records: 4, Bytes: 512}},
					{Bracket: 2, MaxPages: 2, Control: V4ControlCapacity{Records: 4, Bytes: 512}},
				}, V4ControlCapacity{Records: 3, Bytes: 1024})
			}))
			format, err := InspectMVCCSnapshot(ctx, bytes.NewReader(inventorySnapshotBytes(t, s)), 1)
			require.NoError(t, err)
			require.Equal(t, "EKVPBBL2", format)
			require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
				if errors.Is(tc.want, ErrInvalidExportBudget) {
					return stageV4Metadata(tx, s, []byte("migration-v4/corrupt-extra"), []byte{1})
				}
				return damageV4TestCapacity(tx, s, tc.increase, tc.decrease, tc.bumpPages, tc.spendBoth)
			}))
			snap, err := s.Snapshot()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, snap.Close()) })
			var raw bytes.Buffer
			_, err = snap.WriteTo(&raw)
			require.NoError(t, err)
			dst := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.ErrorIs(t, dst.Restore(bytes.NewReader(raw.Bytes())), tc.want)
			_, err = InspectMVCCSnapshot(ctx, bytes.NewReader(raw.Bytes()), 2)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func damageV4TestCapacity(ctx context.Context, s *pebbleStore, increase, decrease int64, bumpPages, spendBoth bool) error {
	if spendBoth {
		for _, bracket := range []uint64{1, 2} {
			if err := StageV4SourceExportRecord(ctx, s, 1, bracket, 0, []byte("opening")); err != nil {
				return err
			}
		}
	}
	first, err := readV4JobCapacity(ctx, s, 1, 1)
	if err != nil {
		return err
	}
	second, err := readV4JobCapacity(ctx, s, 1, 2)
	if err != nil {
		return err
	}
	first.balance.Bytes += increase
	second.balance.Bytes -= decrease
	if bumpPages {
		first.maxPages++
	}
	if err := first.stage(ctx, s, 1, 1); err != nil {
		return err
	}
	return second.stage(ctx, s, 1, 2)
}

func TestV4ParticipantAbortReclaimsCapacityOnce(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	const job = 7
	brackets := []V4BracketCapacity{{Bracket: 1, MaxPages: 2, Control: V4ControlCapacity{Records: 4, Bytes: 512}}}
	terminal := V4ControlCapacity{Records: 3, Bytes: 512}
	plan := [32]byte{7}
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return StageV4JobCapacity(tx, s, job, plan, brackets, terminal)
	}))
	require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return StageV4SourcePreparationReceipt(tx, s, job, []byte("prepared"))
	}))
	abort := []byte("applied catalog abort")
	for _, index := range []uint64{3, 4} {
		require.NoError(t, s.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			return StageV4ParticipantAbort(tx, s, job, abort, nil)
		}))
	}
	after, _, err := readV4IsolatedBudget(ctx, s)
	require.NoError(t, err)
	expected := newV4ControlBudget()
	expected.add(len(v4IsolatedBudgetKey), v4ControlBudgetBytes)
	expected.add(len(v4ParticipantAbortKey(job)), len(abort))
	require.Equal(t, expected.records, after.records)
	require.Equal(t, expected.remainingBytes, after.remainingBytes)
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 5, func(tx context.Context) error {
		return StageV4ParticipantAbort(tx, s, job, []byte("different catalog abort"), nil)
	}), ErrMigrationOwnership)
	require.ErrorIs(t, CheckV4ParticipantUndecided(ctx, s, job), ErrMigrationOwnership)
	_, err = ReadV4SourcePreparationReceipt(ctx, s, job)
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.NoError(t, s.verifyV4IsolatedCapacity(t.Context()))
}

func TestV4GenerationQuotaRejectsInflatedRestoredReservation(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	first, second := [32]byte{1}, [32]byte{2}
	capacity := GenerationCapacity{Rows: 100, Bytes: 4096}
	charge := generationQuotaCharge(capacity)
	total := GenerationCapacity{Rows: 2 * charge.Rows, Bytes: 2 * charge.Bytes}
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		for _, digest := range [][32]byte{first, second} {
			if err := stageV4Metadata(tx, s, v4GenerationKey('r', digest), capacity.encode()); err != nil {
				return err
			}
		}
		return stageV4Metadata(tx, s, []byte(generationPrefix+"usage"), total.encode())
	}))
	require.NoError(t, s.verifyV4GenerationQuota(ctx))
	format, err := InspectMVCCSnapshot(ctx, bytes.NewReader(inventorySnapshotBytes(t, s)), 1)
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)
	capacity.Rows++
	require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return stageV4Metadata(tx, s, v4GenerationKey('r', first), capacity.encode())
	}))
	require.ErrorIs(t, s.verifyV4GenerationQuota(ctx), ErrInvalidExportBudget)
	_, err = InspectMVCCSnapshot(ctx, bytes.NewReader(inventorySnapshotBytes(t, s)), 2)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
}

func TestV4HistoryPrepareReservesAbortOnFullLedger(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	require.NoError(t, s.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return s.StageMVCCActivation(tx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1, Term: 3,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	hold := MVCCHistoryHold{
		Source:             MigrationCaptureIdentity{JobID: 7, SourceGroupID: 2, Generation: 1, Index: 11, Lineage: [32]byte{7}},
		ConfigurationIndex: 1, PrepareIndex: 13,
	}
	const filler = 8
	fillLedger := func(tx context.Context) error {
		ledger, err := readOrInitializeV4AbortLedger(tx, s)
		if err != nil {
			return err
		}
		cost := 2*v4ControlFieldPairBytes + len(v4AbortReserveKey(filler)) + v4SequenceBytes + len(v4ParticipantAbortKey(filler))
		return ReserveV4ParticipantAbort(tx, s, filler, int(ledger.remainingBytes)-cost)
	}
	require.NoError(t, s.ApplyRaftEntry(ctx, 12, fillLedger))
	_, err := s.ApplyV4HistoryPrepare(ctx, 13, hold, 128)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	_, _, exists, err := s.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, s.ApplyRaftEntry(ctx, 14, func(tx context.Context) error {
		return ReleaseV4AbortReserve(tx, s, filler, 0)
	}))
	hold.PrepareIndex = 15
	_, err = s.ApplyV4HistoryPrepare(ctx, 15, hold, 128)
	require.NoError(t, err)
	require.NoError(t, s.ApplyRaftEntry(ctx, 16, fillLedger))
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	restored := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, restored.Restore(&raw))
	require.NoError(t, restored.ApplyRaftEntry(ctx, 17, func(tx context.Context) error {
		if err := StageV4ParticipantAbort(tx, restored, hold.Source.JobID, []byte("applied ABORT"), nil); err != nil {
			return err
		}
		return StageV4AbortHistoryRelease(tx, restored, hold)
	}))
	_, _, exists, err = restored.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestV4LegacyPreparationRequiresResolutionBeforeAbortRecovery(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	const job = 7
	brackets := []V4BracketCapacity{{Bracket: 1, MaxPages: 2, Control: V4ControlCapacity{Records: 4, Bytes: 512}}}
	terminal := V4ControlCapacity{Records: 3, Bytes: 512}
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return ReplayV4LegacyJobCapacity(tx, s, job, [32]byte{7}, brackets, terminal)
	}))
	err := s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return StageV4ParticipantAbort(tx, s, job, []byte("applied ABORT"), nil)
	})
	require.ErrorIs(t, err, ErrMigrationOwnership)
	require.ErrorContains(t, err, "legacy V4 preparation must be resolved")
	require.NoError(t, CheckV4ParticipantUndecided(ctx, s, job))
}

func TestV4LegacyHistoryHoldAfterSnapshot(t *testing.T) {
	ctx := t.Context()
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return s.StageMVCCActivation(tx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1, Term: 3,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	hold := MVCCHistoryHold{
		Source:             MigrationCaptureIdentity{JobID: 7, SourceGroupID: 2, Generation: 1, Index: 11, Lineage: [32]byte{7}},
		ConfigurationIndex: 1, PrepareIndex: 12,
	}
	_, err := s.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	restored := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, restored.Restore(&raw))
	got, _, exists, err := restored.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, hold, got)
	_, err = readV4Metadata(ctx, restored, v4AbortReserveKey(hold.Source.JobID))
	require.ErrorIs(t, err, ErrKeyNotFound, "legacy holds have no guaranteed terminal capacity")
}

func TestV4CommitHistoryReleaseRequiresExactPreparedHold(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	require.NoError(t, s.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return s.StageMVCCActivation(tx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1, Term: 3,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	hold := MVCCHistoryHold{
		Source:             MigrationCaptureIdentity{JobID: 7, SourceGroupID: 2, Generation: 1, Index: 11, Lineage: [32]byte{7}},
		ConfigurationIndex: 1, PrepareIndex: 12,
	}
	_, err := s.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	require.NoError(t, s.ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
		return stageV4Metadata(tx, s, participantDecisionKey(hold.Source.JobID), []byte("verified participant COMMIT"))
	}))
	old := hold
	old.PrepareIndex--
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 14, func(tx context.Context) error {
		return StageV4CommitHistoryRelease(tx, s, old)
	}), ErrStaleMVCCHistoryHold)
	got, _, held, err := s.ReadMVCCHistoryHold(ctx)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, hold, got)
	require.NoError(t, s.ApplyRaftEntry(ctx, 15, func(tx context.Context) error {
		return StageV4CommitHistoryRelease(tx, s, hold)
	}))
}
