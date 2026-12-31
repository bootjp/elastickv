package etcd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

func TestPrivateLabWALConversionRoundTrip(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))

	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
	var upgraded mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &upgraded))
	require.Equal(t, initial.Sequence+1, upgraded.Sequence)
	require.Equal(t, initial.Tag, upgraded.Previous)
	require.NotEqual(t, initial.Boundary.Physical, upgraded.Boundary.Physical)
	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, 0))
	var restored mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &restored))
	for _, source := range []mvccWALRecoveryReceipt{initial, upgraded} {
		var archived mvccWALRecoveryReceipt
		name := fmt.Sprintf("wal-conversion-source-%x.json", source.Tag)
		require.NoError(t, readMVCCWALJournalRecord(dir, name, &archived))
		require.Equal(t, source, archived)
	}
	require.Equal(t, initial.Sequence+2, restored.Sequence)
	require.Equal(t, initial.Boundary, restored.Boundary)
	raw, err := os.ReadFile(filepath.Join(dir, mvccWALCommitFile))
	require.NoError(t, err)
	var legacy map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &legacy))
	require.NotContains(t, legacy, "Version")
	require.NotContains(t, legacy, "Previous")
	require.NoError(t, (&mvccWALJournal{dir: dir, certificate: cert}).recover(t.Context(), nil))
}

func TestPrivateLabWALConversionSettlesPreparation(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))
	index, term := initial.Boundary.Commit+1, initial.Boundary.Term+1
	state := &raftpb.HardState{Term: new(term), Vote: new(uint64(1)), Commit: new(index)}
	p, err := j.prepare(t.Context(), state, []*raftpb.Entry{testMVCCWALEntry(index, term, "prepared")})
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))

	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
	require.NoFileExists(t, filepath.Join(dir, mvccWALPrepareFile))
	var converted mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &converted))
	require.Equal(t, p.Sequence+1, converted.Sequence)
	require.Equal(t, index, converted.Boundary.Commit)
	require.Equal(t, mvccWALV2, converted.Version)
}

func TestPrivateLabWALConversionAcquiresIndependentOwnership(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("native WAL observer required")
	}
	dir, provisionDir := t.TempDir(), t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	p := mvccRecoveryProvision{Key: testMVCCReceiptKey, Receipt: initial}
	copy(p.Introduced[:], p.introductionTag())
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	j := &mvccWALJournal{dir: dir, certificate: p.certificate()}
	initErr := j.initialize(t.Context())
	cfg := OpenConfig{DataDir: dir, GroupID: initial.Binding.Group, NodeID: initial.Binding.Replica}
	require.NoError(t, initErr)
	proof, err := json.Marshal(p)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(mvccProvisionFile(provisionDir, cfg.GroupID), proof, 0o600))
	lockErr := convertPrivateLabMVCCWAL(t.Context(), cfg, provisionDir, privateLabWALUpgrade)
	require.NoError(t, owner.Close())
	require.ErrorIs(t, lockErr, syscall.EWOULDBLOCK)
	require.NoError(t, convertPrivateLabMVCCWAL(t.Context(), cfg, provisionDir, privateLabWALUpgrade))
	require.NoError(t, convertPrivateLabMVCCWAL(t.Context(), cfg, provisionDir, privateLabWALUpgrade))
	owner, err = AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	j.experimentalV2 = true
	require.NoError(t, j.recover(t.Context(), nil))
	storage := openMVCCWALTestStorage(t, j)
	b := j.current.Boundary
	i := b.Last + 1
	require.NoError(t, storage.Save(&raftpb.HardState{Term: new(b.Term + 1), Commit: &i}, []*raftpb.Entry{testMVCCWALEntry(i, b.Term+1, "after upgrade")}))
	require.NoError(t, storage.Close())
	require.NoError(t, owner.Close())
	require.NoError(t, convertPrivateLabMVCCWAL(t.Context(), cfg, provisionDir, privateLabWALRollback))
	require.NoError(t, convertPrivateLabMVCCWAL(t.Context(), cfg, provisionDir, privateLabWALRollback))
	owner, err = AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	legacy := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, legacy.recover(t.Context(), nil))
	require.Equal(t, initial.Sequence+3, legacy.current.Sequence)
	require.Equal(t, i, legacy.current.Boundary.Commit)
	require.Equal(t, "after upgrade", string(legacy.log[len(legacy.log)-1].GetData()))
}

func TestPrivateLabWALRollbackRejectsV2SnapshotGeneration(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
	var previous mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &previous))
	next := previous
	next.Binding.Generation[0] ^= 0x80
	next.Sequence = 0
	next.Previous = [32]byte{}
	next.Boundary.SnapshotIndex = previous.Boundary.Commit + 1
	next.Boundary.SnapshotTerm = previous.Boundary.Term
	next.Boundary.Commit = next.Boundary.SnapshotIndex
	next.Boundary.Last = next.Boundary.Commit
	next.Tag, err = next.tag(cert.key)
	require.NoError(t, err)
	generation := mvccSnapshotGeneration{Previous: previous, Next: next}
	generation.Tag, err = generation.tag(cert.key)
	require.NoError(t, err)
	fsmDir := filepath.Join(dir, "fsm.db")
	require.NoError(t, os.MkdirAll(fsmDir, 0o700))
	require.NoError(t, writeMVCCWALJournalRecord(fsmDir, atomicdir.SnapshotGenerationFile, generation))
	require.ErrorContains(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, 0), "legacy compatibility")
	var readback mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &readback))
	require.Equal(t, previous, readback)

	generation.Encryption = &encryption.PreparedSnapshotEncryption{}
	generation.Tag, err = generation.tag(cert.key)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(fsmDir, atomicdir.SnapshotGenerationFile, generation))
	require.ErrorContains(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, 0), "selected snapshot encryption sidecar")
	sidecar := filepath.Join(dir, "sidecar")
	require.ErrorContains(t, j.recoverSnapshotEncryption(t.Context(), sidecar, nil), "WAL receipt requires an explicitly supported version")
	require.NoFileExists(t, sidecar)
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &readback))
	require.Equal(t, previous, readback)
}

func TestPrivateLabWALConversionPreservesReceiptOnDamage(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	commitFile := filepath.Join(dir, mvccWALCommitFile)
	before, err := os.ReadFile(commitFile)
	require.NoError(t, err)
	path := filepath.Join(dir, walDirName, initial.Boundary.LastSegment)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	offset := initial.Boundary.LastRecordEnd - 1
	var damaged [1]byte
	_, err = f.ReadAt(damaged[:], offset)
	require.NoError(t, err)
	damaged[0] ^= 0x80
	_, err = f.WriteAt(damaged[:], offset)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	require.Error(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
	after, err := os.ReadFile(commitFile)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestPrivateLabWALConversionRejectsSnapshotOnlyLegacyCut(t *testing.T) {
	j, snapshot := newSnapshotOnlyWALV2TestJournal(t)
	walDir := filepath.Join(j.dir, walDirName)
	meta := snapshot.GetMetadata()
	w, err := wal.Open(zap.NewNop(), walDir, &walpb.Snapshot{Index: meta.Index, Term: meta.Term})
	require.NoError(t, err)
	_, state, entries, err := w.ReadAll()
	require.NoError(t, err)
	require.Empty(t, entries)
	priorSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 1
	t.Cleanup(func() { wal.SegmentSizeBytes = priorSize })
	require.NoError(t, w.Save(state, nil))
	require.NoError(t, w.Close())

	// The independent scanner can follow the physical files, while the
	// native snapshot selection starts after the segment with the marker.
	boundary, _, err := readMVCCWALFrom(t.Context(), j.dir, walDir, "")
	require.NoError(t, err)
	legacy := j.current
	legacy.Version = 0
	legacy.Previous = [32]byte{}
	legacy.Boundary = boundary
	legacy.Tag, err = legacy.tag(j.certificate.key)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, legacy))
	j.current = legacy
	_, err = j.scanConversionBoundary(t.Context(), nil, mvccWALV2)
	require.ErrorContains(t, err, "replay WAL using native reader")
	var readback mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &readback))
	require.Equal(t, legacy, readback)
}

func TestPrivateLabWALConversionRejectsMarkerLossDuringLegacyRedo(t *testing.T) {
	original := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = original })
	j, _ := newSnapshotOnlyWALV2TestJournal(t)
	legacy := j.certificate.receipt
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, legacy))
	require.NoError(t, j.recover(t.Context(), nil))
	b := legacy.Boundary
	p, err := j.prepare(t.Context(), &raftpb.HardState{Term: new(b.Term + 1), Commit: new(b.Commit)}, nil)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p))
	wal.SegmentSizeBytes = b.LastRecordEnd
	require.ErrorContains(t, j.recoverConversionSource(t.Context(), nil), "hide the authenticated snapshot marker")
	var old mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &old))
	require.Equal(t, legacy, old)
	require.NoError(t, j.loadCurrentWAL(t.Context()))
	require.FileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
}
