package etcd

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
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

func TestPrivateLabWALConversionChecksExistingArchive(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	name := fmt.Sprintf("wal-conversion-source-%x.json", initial.Tag)
	stale := initial
	stale.Sequence++
	require.NoError(t, writeMVCCWALJournalRecord(dir, name, stale))
	before, err := os.ReadFile(filepath.Join(dir, mvccWALCommitFile))
	require.NoError(t, err)
	require.ErrorContains(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2), "archive differs")
	after, err := os.ReadFile(filepath.Join(dir, mvccWALCommitFile))
	require.NoError(t, err)
	require.Equal(t, before, after)
	var got mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(dir, name, &got))
	require.Equal(t, stale, got)
	require.NoError(t, writeMVCCWALJournalRecord(dir, name, initial))
	require.NoError(t, j.convertOwnedPrivateLabWAL(t.Context(), owner, nil, mvccWALV2))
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

func TestWALJournalConversionRejectsSupersededControlEntry(t *testing.T) {
	j, s := openMVCCWALTestJournal(t, t.TempDir())
	b := j.current.Boundary
	index := b.Last + 1
	old := testMVCCWALEntry(index, b.Term, "old")
	old.Data = encodeProposalEnvelope(1, []byte{fsmwire.OpRegistration})
	require.NoError(t, s.Save(nil, []*raftpb.Entry{old}))
	next := testMVCCWALEntry(index, b.Term+1, "new")
	next.Data = encodeProposalEnvelope(2, []byte("plain"))
	original := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = original })
	wal.SegmentSizeBytes = j.current.Boundary.LastRecordEnd
	require.NoError(t, s.Save(&raftpb.HardState{Term: new(b.Term + 1), Commit: &index}, []*raftpb.Entry{next}))
	wal.SegmentSizeBytes = original
	checkpoint := index + 1
	e := testMVCCWALEntry(checkpoint, b.Term+1, "plain")
	e.Data = encodeProposalEnvelope(3, []byte("plain"))
	require.NoError(t, s.Save(&raftpb.HardState{Term: new(b.Term + 1), Commit: &checkpoint}, []*raftpb.Entry{e}))
	require.NoError(t, s.SaveSnap(&raftpb.Snapshot{Metadata: testSnapshotMetadata(checkpoint, b.Term+1, []uint64{1}), Data: []byte("checkpoint")}))
	require.NoError(t, s.Close())
	dir := filepath.Join(j.dir, walDirName)
	image, err := readActiveMVCCWAL(dir, b.FirstSegment)
	require.NoError(t, err)
	require.Equal(t, next.Data, image.entries[index].Data)
	require.NoError(t, verifyPlainWALConversionEntry(image.entries[index]))
	require.NotEqual(t, b.FirstSegment, j.current.Boundary.LastSegment)
	require.NotEqual(t, b.FirstSegment, j.current.Boundary.FirstSegment)
	require.NoError(t, os.WriteFile(filepath.Join(j.dir, "raft-engine"), []byte("etcd\n"), 0o600))
	require.ErrorContains(t, j.verifyOfflineWALConversionScope(t.Context(), func(io.Reader) error { return nil }), "does not support encryption")
	_, err = readPlainWALHistory(t.Context(), dir, b.FirstSegment)
	require.ErrorContains(t, err, "does not support encryption")
}

func checkPendingControlRefusal(t *testing.T, j *mvccWALJournal, provisionDir string) {
	t.Helper()
	b := j.current.Boundary
	entry := testMVCCWALEntry(b.Last+1, b.Term, "unused")
	entry.Data = encodeProposalEnvelope(1, []byte{fsmwire.OpRegistration})
	p, err := j.prepare(t.Context(), nil, []*raftpb.Entry{entry})
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p))
	before, err := os.ReadFile(filepath.Join(j.dir, mvccWALCommitFile))
	require.NoError(t, err)
	id := j.current.Binding
	err = ConvertWALJournal(t.Context(), j.dir, provisionDir, id.Group, id.Replica, WALJournalUpgrade, func(io.Reader) error { return nil })
	require.ErrorContains(t, err, "does not support encryption")
	after, err := os.ReadFile(filepath.Join(j.dir, mvccWALCommitFile))
	require.NoError(t, err)
	require.Equal(t, before, after)
	var pending mvccWALPreparation
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, &pending))
	require.Equal(t, p, pending)
}

func TestWALJournalConvertedPreparationStartsInspection(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("native WAL observer required")
	}
	dir, provisionDir := t.TempDir(), t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	initial.Binding.Group = 7
	var err error
	initial.Tag, err = initial.tag(testMVCCReceiptKey)
	require.NoError(t, err)
	p := mvccRecoveryProvision{Key: testMVCCReceiptKey, Receipt: initial}
	copy(p.Introduced[:], p.introductionTag())
	provision, err := json.Marshal(p)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(mvccProvisionFile(provisionDir, initial.Binding.Group), provision, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "raft-engine"), []byte("etcd\n"), 0o600))
	j := &mvccWALJournal{dir: dir, certificate: p.certificate()}
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))

	checkPendingControlRefusal(t, j, provisionDir)
	const datum = "prepared plaintext marker"
	payload := encodeProposalEnvelope(123, []byte(datum))
	index, term := initial.Boundary.Commit+1, initial.Boundary.Term+1
	entry := testMVCCWALEntry(index, term, "unused")
	entry.Data = payload
	prepared, err := j.prepare(t.Context(), &raftpb.HardState{Term: new(term), Commit: new(index)}, []*raftpb.Entry{entry})
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, prepared))

	called := false
	require.NoError(t, ConvertWALJournal(t.Context(), dir, provisionDir, initial.Binding.Group, initial.Binding.Replica, WALJournalUpgrade,
		func(io.Reader) error { called = true; return nil }))
	require.True(t, called)
	require.NoFileExists(t, filepath.Join(dir, mvccWALPrepareFile))

	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	recovery, err := OpenMVCCRecovery(dir, provisionDir, initial.Binding.Group, initial.Binding.Replica, owner)
	require.NoError(t, err)
	require.NoError(t, recovery.EnableConvertedWAL(false, false))
	j = recovery.journal
	require.NoError(t, j.startOwnedWAL(OpenConfig{}))
	require.False(t, j.experimentalV2)
	require.Equal(t, mvccWALV2, j.current.Version)
	require.Equal(t, prepared.Sequence+1, j.current.Sequence)
	require.Equal(t, index, j.current.Boundary.Commit)
	require.Equal(t, payload, j.log[len(j.log)-1].GetData())

	native := openMVCCWALTestStorage(t, j)
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	engine := &Engine{persist: native, closeCh: make(chan struct{})}
	engine.startWALV2Scrub()
	t.Cleanup(engine.stopWALV2Scrub)
	func() {
		native.mu.Lock()
		defer native.mu.Unlock()
		require.NotNil(t, native.scrub)
		require.EqualValues(t, 32<<20, native.scrub.policy.maxBytes)
		require.EqualValues(t, 32<<20, native.scrub.policy.rate)
		require.Equal(t, 10*time.Second, native.scrub.policy.interval)
		deadline := engine.walV2Deadline.Load()
		require.NotNil(t, deadline, "converted startup must arm admission expiry")
		require.Equal(t, native.scrub.lastVerified.Add(time.Minute), *deadline)
	}()
	require.Eventually(t, func() bool {
		native.mu.Lock()
		defer native.mu.Unlock()
		return native.scrub != nil && native.scrub.firstScan != nil && native.scrub.firstScan.Sequence == j.current.Sequence
	}, 25*time.Second, 25*time.Millisecond)
	func() {
		native.mu.Lock()
		defer native.mu.Unlock()
		require.NotNil(t, native.scrub)
		damageV2Entry(t, j, datum)
	}()
	select {
	case <-engine.closeCh:
		require.ErrorContains(t, engine.walV2QuarantineError(), "WAL v2 quarantine")
	case <-time.After(25 * time.Second):
		t.Fatal("periodic verification did not quarantine converted WAL")
	}
}
