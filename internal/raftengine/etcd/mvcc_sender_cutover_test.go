package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestMVCCSenderCutoverSurvivesRestartAndRejectsTampering(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	first := f.node(t, 3, 3, f.after, nil)
	testutil.RequireType[*promotionReceiptTestFSM](t, first.fsm).add = raftengine.AppliedEntryIdentity{}
	j := &mvccWALJournal{dir: t.TempDir()}
	j.current.Boundary.Commit = 3
	require.NoError(t, first.openMVCCSenderCutover(t.Context(), j, 3))
	require.True(t, first.legacyMVCCSender(f.request))
	newEnrollment := f.request
	newEnrollment.AddedIndex = 4
	require.False(t, first.legacyMVCCSender(newEnrollment))

	reopened := f.node(t, 3, 3, f.after, nil)
	testutil.RequireType[*promotionReceiptTestFSM](t, reopened.fsm).add = raftengine.AppliedEntryIdentity{}
	require.NoError(t, reopened.openMVCCSenderCutover(t.Context(), j, 1))
	require.True(t, reopened.legacyMVCCSender(f.request))

	var record mvccSenderCutover
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccSenderCutoverFile, &record))
	record.Index++
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccSenderCutoverFile, record))
	invalid := f.node(t, 3, 3, f.after, nil)
	require.ErrorIs(t, invalid.openMVCCSenderCutover(t.Context(), j, 3), errMVCCPromotionCertificate)
}

func TestMVCCSenderCutoverMissingAfterNewEnrollmentFailsClosed(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	e := f.node(t, 3, 3, f.after, nil)
	j := &mvccWALJournal{dir: t.TempDir()}
	j.current.Boundary.Commit = 3
	require.ErrorIs(t, e.openMVCCSenderCutover(t.Context(), j, 3), errMVCCPromotionCertificate)
	require.NoFileExists(t, filepath.Join(j.dir, mvccSenderCutoverFile))

	testutil.RequireType[*promotionReceiptTestFSM](t, e.fsm).add = raftengine.AppliedEntryIdentity{}
	require.NoError(t, e.openMVCCSenderCutover(t.Context(), j, 3))
	require.NoError(t, os.Remove(filepath.Join(j.dir, mvccSenderCutoverFile)))
	require.NoError(t, e.openMVCCSenderCutover(t.Context(), j, 3))
}

func TestMVCCSenderCutoverAllowsImportedSnapshotIdentity(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	e := f.node(t, 2, 3, f.after, nil)
	j := &mvccWALJournal{dir: t.TempDir()}
	j.current.Binding = mvccWALRecoveryBinding{Group: 7, Replica: 2, Lineage: f.request.Lineage, Generation: [16]byte{4}}
	j.current.Boundary.Commit = 3
	j.received = &mvccSnapshotGeneration{Next: j.current}
	j.received.Next.Boundary.SnapshotIndex = f.receipt.Add.Index
	require.NoError(t, e.openMVCCSenderCutover(t.Context(), j, 3))
	require.FileExists(t, filepath.Join(j.dir, mvccSenderCutoverFile))

	require.NoError(t, os.Remove(filepath.Join(j.dir, mvccSenderCutoverFile)))
	j.received.Next.Boundary.SnapshotIndex = f.receipt.Add.Index - 1
	require.ErrorIs(t, e.openMVCCSenderCutover(t.Context(), j, 3), errMVCCPromotionCertificate)
}

func TestMVCCSenderCutoverAdvancesWithAuthenticatedSnapshotGeneration(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	j := &mvccWALJournal{dir: t.TempDir()}
	j.current.Binding = mvccWALRecoveryBinding{Group: 7, Replica: 3, Lineage: f.request.Lineage, Generation: [16]byte{4}}
	j.current.Boundary.Commit = 1
	first := f.node(t, 3, 1, f.before, nil)
	testutil.RequireType[*promotionReceiptTestFSM](t, first.fsm).add = raftengine.AppliedEntryIdentity{}
	require.NoError(t, first.openMVCCSenderCutover(t.Context(), j, 1))

	imported := f.request
	imported.AddedIndex = 3
	j.current.Boundary.Commit = 4
	j.current.Boundary.SnapshotIndex = 4
	j.received = &mvccSnapshotGeneration{Next: j.current}
	receiver := f.node(t, 3, 4, f.after, nil)
	state := testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm)
	state.request, state.add = imported, raftengine.AppliedEntryIdentity{}
	require.NoError(t, receiver.openMVCCSenderCutover(t.Context(), j, 4))
	require.True(t, receiver.legacyMVCCSender(imported))

	j.received = nil
	restarted := f.node(t, 3, 4, f.after, nil)
	require.NoError(t, restarted.openMVCCSenderCutover(t.Context(), j, 4))
	require.True(t, restarted.legacyMVCCSender(imported), "advanced cutover survives restart")
}
