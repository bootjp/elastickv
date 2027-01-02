package etcd

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	raft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALJournalAuthenticatesRaftStartupAndApply(t *testing.T) {
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, marker store.MVCCActivation, recovered uint64) ([32]byte, error) {
		if marker != activation || recovered != j.current.Boundary.Commit {
			return [32]byte{}, errors.New("startup uses a different authenticated commit")
		}
		return j.current.Tag, nil
	})
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verify)
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	cfg.directoryOwnership = owner
	_, err = Open(t.Context(), cfg)
	require.ErrorContains(t, err, "authenticated WAL exists without its local recovery configuration")
	cfg.mvccWALJournal = j
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	writeSnapshotCrashValue(t, e, "journaled", 2)
	value, err := st.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	require.Equal(t, "journaled", string(value))
	require.NoError(t, e.Close())
	require.NoError(t, j.recover(t.Context(), nil))
	storage := openMVCCWALTestStorage(t, j)
	committed := j.current.Boundary.Commit
	require.Positive(t, j.current.Sequence)
	last := j.log[committed-j.current.Boundary.SnapshotIndex-1]
	require.NoError(t, authorizeMVCCApply(storage, committed-1, []*raftpb.Entry{last}))
	different := proto.CloneOf(last)
	different.Data = []byte("other committed data")
	require.ErrorContains(t, authorizeMVCCApply(storage, committed-1, []*raftpb.Entry{different}), "differs")
	require.ErrorContains(t, authorizeMVCCApply(storage, committed, []*raftpb.Entry{last}), "outside")

	// Reopen both sides from disk, using fresh runtime and clock state.
	require.NoError(t, storage.Close())
	require.NoError(t, st.Close())
	recoveredStore, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	st = recoveredStore
	j = &mvccWALJournal{dir: dir, certificate: cert}
	cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verify)
	cfg.mvccWALJournal = j
	reopened, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	before, err := st.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	require.Equal(t, "journaled", string(before))
	writeSnapshotCrashValue(t, reopened, "after restart", 3)
	value, err = st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, "after restart", string(value))
}

func TestMVCCWALCheckpointRedoAndNextUpdateUseSameBoundary(t *testing.T) {
	for _, phase := range []string{"prepared", "marker-synced", "committed"} {
		t.Run(phase, func(t *testing.T) {
			j, next := interruptMVCCWALCheckpoint(t, t.TempDir(), phase)
			checkMVCCWALCheckpointRestart(t, j, next)
		})
	}
}

func TestMVCCWALCheckpointReleasesOnlySegmentsBeforeItsRecoveryWindow(t *testing.T) {
	segmentSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 4 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = segmentSize })
	dir := t.TempDir()
	j, storage := openMVCCWALTestJournal(t, dir)
	before := j.current.Boundary
	term := before.Term
	n := before.Commit + 1
	indexAtCheckpoint := n + 5
	body := strings.Repeat("data", 4<<10)
	for index := n; index <= indexAtCheckpoint; index++ {
		state := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(before.Vote), Commit: proto.Uint64(index)}
		require.NoError(t, storage.Save(state, []*raftpb.Entry{testMVCCWALEntry(index, term, body)}))
	}
	checkpoint := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(indexAtCheckpoint), Term: proto.Uint64(term), ConfState: &raftpb.ConfState{Voters: []uint64{1}},
		},
		Data: []byte("new snapshot base"),
	}
	observations := 0
	j.observeReadback = func(float64) { observations++ }
	require.NoError(t, storage.SaveSnap(checkpoint))
	require.Equal(t, 1, observations)
	after := j.current.Boundary
	require.Equal(t, indexAtCheckpoint, after.SnapshotIndex)
	require.Greater(t, after.FirstSegment, before.FirstSegment)
	require.NoError(t, storage.Release(checkpoint))
	require.NoError(t, storage.Close())
	walDir := filepath.Join(dir, walDirName)
	require.NoError(t, purgeWALAfterCheckpoint(storage, walDir, 1))
	require.NoFileExists(t, filepath.Join(walDir, before.FirstSegment))
	require.FileExists(t, filepath.Join(walDir, after.FirstSegment))
	require.NoError(t, j.recover(t.Context(), nil))
	require.Equal(t, after, j.current.Boundary)
}

func interruptMVCCWALCheckpoint(t *testing.T, dir, phase string) (*mvccWALJournal, uint64) {
	t.Helper()
	j, storage := openMVCCWALTestJournal(t, dir)
	defer func() { require.NoError(t, storage.Close()) }()
	before := j.current.Boundary
	n := before.Commit + 1
	state := &raftpb.HardState{Term: proto.Uint64(before.Term), Vote: proto.Uint64(before.Vote), Commit: proto.Uint64(n)}
	require.NoError(t, storage.Save(state, []*raftpb.Entry{
		testMVCCWALEntry(n, before.Term, "one"),
		testMVCCWALEntry(n+1, before.Term, "two"),
	}))
	snapshot := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(n), Term: proto.Uint64(before.Term), ConfState: &raftpb.ConfState{Voters: []uint64{1}},
		},
		Data: []byte("snapshot at one"),
	}
	ahead := proto.CloneOf(snapshot)
	ahead.Metadata.Index = proto.Uint64(n + 1)
	require.ErrorContains(t, storage.SaveSnap(ahead), "committed interval")
	require.NoFileExists(t, filepath.Join(dir, snapDirName, raftSnapshotFileName(ahead)))
	if phase == "committed" {
		require.NoError(t, storage.SaveSnap(snapshot))
		return j, n
	}
	require.NoError(t, storage.persistRaftSnapshotFile(snapshot))
	p, err := j.prepareCheckpoint(t.Context(), snapshot)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))
	if phase == "marker-synced" {
		require.NoError(t, storage.writeRaftSnapshotMarker(snapshot))
		require.NoError(t, storage.Sync())
	}
	return j, n
}

func checkMVCCWALCheckpointRestart(t *testing.T, j *mvccWALJournal, index uint64) {
	t.Helper()
	require.NoError(t, j.recover(t.Context(), nil))
	require.Equal(t, index, j.current.Boundary.SnapshotIndex)
	require.Equal(t, index, j.current.Boundary.Commit)
	require.Equal(t, index+1, j.current.Boundary.Last)
	require.Len(t, j.log, 1)
	require.Equal(t, "two", string(j.log[0].GetData()))
	base := j.current.Boundary.BaseDigest
	storage := openMVCCWALTestStorage(t, j)
	state := &raftpb.HardState{
		Term: proto.Uint64(j.current.Boundary.Term), Vote: proto.Uint64(j.current.Boundary.Vote), Commit: proto.Uint64(index + 1),
	}
	require.NoError(t, storage.Save(state, nil))
	require.NoError(t, storage.Close())
	require.NoError(t, j.recover(t.Context(), nil))
	require.Equal(t, base, j.current.Boundary.BaseDigest)
	require.Equal(t, index+1, j.current.Boundary.Commit)
}

func openMVCCWALTestJournal(t *testing.T, dir string) (*mvccWALJournal, *nativeRaftStorage) {
	t.Helper()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))
	return j, openMVCCWALTestStorage(t, j)
}

func openMVCCWALTestStorage(t testing.TB, j *mvccWALJournal) *nativeRaftStorage {
	t.Helper()
	base := walpb.Snapshot{Index: proto.Uint64(j.current.Boundary.SnapshotIndex), Term: proto.Uint64(j.current.Boundary.SnapshotTerm)}
	w, _, _, err := openAndReadWAL(zap.NewNop(), filepath.Join(j.dir, walDirName), base)
	require.NoError(t, err)
	storage := newNativeRaftStorage(zap.NewNop(), w, filepath.Join(j.dir, snapDirName))
	storage.mvccJournal = j
	return storage
}

func TestMVCCWALRedoReplacesPartiallyWrittenUncommittedTail(t *testing.T) {
	j, p := interruptMVCCWALUpdate(t, t.TempDir())
	require.NoError(t, j.recover(t.Context(), nil))
	checkMVCCWALUpdateResult(t, j, p.After)

	// An interruption between commit replacement and prepare removal is
	// idempotent even after another restart.
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p))
	require.NoError(t, j.recover(t.Context(), nil))
	require.NoFileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
}

func TestMVCCWALOrdinaryUpdateInterruption(t *testing.T) {
	for _, tc := range []struct {
		name, phase string
		segments    bool
	}{
		{name: "later record torn", phase: "later-torn"},
		{name: "later record torn across segments", phase: "later-torn", segments: true},
		{name: "WAL synced before authenticated commit", phase: "synced"},
		{name: "WAL synced across segments before authenticated commit", phase: "synced", segments: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.segments {
				old := wal.SegmentSizeBytes
				wal.SegmentSizeBytes = 4 << 10
				t.Cleanup(func() { wal.SegmentSizeBytes = old })
			}
			j, p, want, originalLen := interruptMVCCWALOrdinaryUpdate(t, t.TempDir(), tc.phase, tc.segments)
			for restart := 0; restart < 2; restart++ {
				reopened := &mvccWALJournal{dir: j.dir, certificate: j.certificate}
				require.NoError(t, reopened.recover(t.Context(), nil))
				checkMVCCWALOrdinaryUpdate(t, reopened, p, want, originalLen)
			}
		})
	}
}

func checkMVCCWALOrdinaryUpdate(t *testing.T, j *mvccWALJournal, p mvccWALPreparation, want [2][]byte, originalLen int) {
	t.Helper()
	require.Equal(t, p.Sequence, j.current.Sequence)
	require.Equal(t, p.After, j.current.Boundary.logical())
	require.Len(t, j.log, originalLen+2, "restart must not duplicate committed entries")
	require.Equal(t, want[0], j.log[originalLen].GetData())
	require.Equal(t, want[1], j.log[originalLen+1].GetData())
	require.NoFileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
	storage := openMVCCWALTestStorage(t, j)
	require.NoError(t, authorizeMVCCApply(storage, j.log[originalLen].GetIndex()-1, j.log[originalLen:]))
	require.ErrorContains(t, authorizeMVCCApply(storage, p.After.Commit, j.log[originalLen+1:]), "outside")
	require.NoError(t, storage.Close())
}

func interruptMVCCWALOrdinaryUpdate(t *testing.T, dir, phase string, segments bool) (*mvccWALJournal, mvccWALPreparation, [2][]byte, int) {
	t.Helper()
	j, storage := openMVCCWALTestJournal(t, dir)
	before := j.current.Boundary
	n, term := before.Last+1, before.Term+1
	originalLen := len(j.log)
	want := [2][]byte{[]byte("first"), []byte("second")}
	if segments {
		want = [2][]byte{bytes.Repeat([]byte("b"), 8<<10), bytes.Repeat([]byte("c"), 8<<10)}
	}
	entries := []*raftpb.Entry{testMVCCWALEntry(n, term, string(want[0])), testMVCCWALEntry(n+1, term, string(want[1]))}
	state := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(1), Commit: proto.Uint64(n + 1)}
	p, err := j.prepare(t.Context(), state, entries)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))
	switch phase {
	case "later-torn":
		physicalState := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(1), Commit: proto.Uint64(before.Commit)}
		require.NoError(t, storage.Storage.Save(physicalState, entries[:1]))
		require.NoError(t, storage.Storage.Sync())
		first, _, err := readMVCCWALWithHash(t.Context(), dir, filepath.Join(dir, walDirName), before.FirstSegment)
		require.NoError(t, err)
		require.NoError(t, storage.Storage.Save(nil, entries[1:]))
		require.NoError(t, storage.Storage.Sync())
		second, _, err := readMVCCWALWithHash(t.Context(), dir, filepath.Join(dir, walDirName), before.FirstSegment)
		require.NoError(t, err)
		if segments {
			require.NotEqual(t, first.boundary.LastSegment, second.boundary.LastSegment)
		}
		require.NoError(t, storage.Close())
		segment, end := second.boundary.LastSegment, second.boundary.LastRecordEnd-12
		if segments {
			// etcd rolls over only after writing the large entry. The new
			// segment holds its prologue; the entry is in the old segment.
			segment, end = first.boundary.LastSegment, first.boundary.LastRecordEnd+12
		}
		path := filepath.Join(dir, walDirName, segment)
		beforeTear, err := os.ReadFile(path)
		require.NoError(t, err)
		require.True(t, bytes.Contains(beforeTear, want[1]), "tear the second entry, not the rollover prologue")
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		require.NoError(t, err)
		require.NoError(t, file.Truncate(end))
		require.NoError(t, file.Sync())
		require.NoError(t, file.Close())
		afterTear, err := os.ReadFile(path)
		require.NoError(t, err)
		require.False(t, bytes.Contains(afterTear, want[1]), "second entry must actually be torn")
	case "synced":
		firstState := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(1), Commit: proto.Uint64(before.Commit)}
		require.NoError(t, storage.Storage.Save(firstState, entries[:1]))
		require.NoError(t, storage.Storage.Sync())
		first, _, err := readMVCCWALWithHash(t.Context(), dir, filepath.Join(dir, walDirName), before.FirstSegment)
		require.NoError(t, err)
		require.NoError(t, storage.Storage.Save(state, entries[1:]))
		require.NoError(t, storage.Storage.Sync())
		second, _, err := readMVCCWALWithHash(t.Context(), dir, filepath.Join(dir, walDirName), before.FirstSegment)
		require.NoError(t, err)
		if segments {
			require.NotEqual(t, first.boundary.LastSegment, second.boundary.LastSegment)
		}
		require.NoError(t, storage.Close())
	default:
		t.Fatalf("unknown interruption phase %q", phase)
	}
	return j, p, want, originalLen
}

func interruptMVCCWALUpdate(t *testing.T, dir string) (*mvccWALJournal, mvccWALPreparation) {
	t.Helper()
	j, storage := openMVCCWALTestJournal(t, dir)
	initial := j.current
	n := initial.Boundary.Commit + 1
	term := initial.Boundary.Term + 1
	first := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(1), Commit: proto.Uint64(n - 1)}
	require.NoError(t, storage.Save(first, []*raftpb.Entry{testMVCCWALEntry(n, term, "a")}))
	require.Equal(t, uint64(1), j.current.Sequence)
	previous := j.current.Boundary
	update := []*raftpb.Entry{testMVCCWALEntry(n, term+1, "b"), testMVCCWALEntry(n+1, term+1, "c")}
	commit := &raftpb.HardState{Term: proto.Uint64(term + 1), Vote: proto.Uint64(1), Commit: proto.Uint64(n + 1)}
	p, err := j.prepare(t.Context(), commit, update)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))
	require.NoError(t, storage.Storage.Save(first, update[:1]))
	require.NoError(t, storage.Close())

	// Keep a prefix of the first replacement record. The physical prefix
	// through the previous uncommitted version remains intact.
	segment, err := os.OpenFile(filepath.Join(dir, walDirName, previous.LastSegment), os.O_WRONLY, 0)
	require.NoError(t, err)
	require.NoError(t, segment.Truncate(previous.LastRecordEnd+12))
	require.NoError(t, segment.Sync())
	require.NoError(t, segment.Close())
	return j, p
}

func checkMVCCWALUpdateResult(t *testing.T, j *mvccWALJournal, after mvccWALRecoveryBoundary) {
	t.Helper()
	require.Equal(t, uint64(2), j.current.Sequence)
	require.Equal(t, after, j.current.Boundary.logical())
	require.Equal(t, []byte("b"), j.log[len(j.log)-2].GetData())
	require.Equal(t, []byte("c"), j.log[len(j.log)-1].GetData())
}

func TestMVCCWALRedoReopensAfterExchangeBeforeConfirm(t *testing.T) {
	dir := t.TempDir()
	j, p := interruptMVCCWALUpdate(t, dir)
	stage, err := os.MkdirTemp(dir, mvccWALRedoPrefix)
	require.NoError(t, err)
	walDir := filepath.Join(dir, walDirName)
	require.NoError(t, copyMVCCWALPrefix(walDir, stage, j.current.Boundary))
	_, err = j.replayWALStage(t.Context(), stage, p, nil)
	require.NoError(t, err)
	require.NoError(t, baselineAtomicExchange(walDir, stage))
	require.NoError(t, syncDir(dir))
	require.NoError(t, j.recover(t.Context(), nil))
	checkMVCCWALUpdateResult(t, j, p.After)
	require.NoDirExists(t, stage)
}

type mvccWALPowerFixture struct {
	Initial     mvccWALRecoveryReceipt
	After       mvccWALRecoveryBoundary
	Snapshot    uint64
	OriginalLen int
	First       []byte
	Second      []byte
}

func TestMVCCWALJournalPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT")
	if mode == "" {
		t.Skip("requires a disposable VM")
	}
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	require.NotEmpty(t, dir)
	phase := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE")
	const fixtureFile = "mvcc-journal-power-fixture.json"
	if mode == "cut" {
		require.NoError(t, os.MkdirAll(dir, 0o700))
		var fixture mvccWALPowerFixture
		switch phase {
		case "torn":
			j, p := interruptMVCCWALUpdate(t, dir)
			fixture.Initial, fixture.After = j.certificate.receipt, p.After
		case "ordinary-later-torn", "ordinary-later-torn-segments", "ordinary-synced", "ordinary-synced-segments":
			fixture = cutMVCCWALOrdinaryPhase(t, dir, phase)
		case "prepared", "marker-synced", "committed":
			j, index := interruptMVCCWALCheckpoint(t, dir, phase)
			fixture.Initial, fixture.Snapshot = j.certificate.receipt, index
		default:
			t.Fatalf("unknown interruption phase %q", phase)
		}
		require.NoError(t, writeMVCCWALJournalRecord(dir, fixtureFile, fixture))
		require.NoError(t, syncDir(filepath.Dir(dir)))
		stopSnapshotCrashProcess()
	}
	require.Equal(t, "verify", mode)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	var fixture mvccWALPowerFixture
	require.NoError(t, readMVCCWALJournalRecord(dir, fixtureFile, &fixture))
	cert := mvccStartupCertificate{keyID: fixture.Initial.KeyID, key: testMVCCReceiptKey, binding: fixture.Initial.Binding, receipt: fixture.Initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	if fixture.Snapshot != 0 {
		checkMVCCWALCheckpointRestart(t, j, fixture.Snapshot)
		return
	}
	require.NoError(t, j.recover(t.Context(), nil))
	if fixture.First != nil {
		var p mvccWALPreparation
		p.Sequence, p.After = 1, fixture.After
		checkMVCCWALOrdinaryUpdate(t, j, p, [2][]byte{fixture.First, fixture.Second}, fixture.OriginalLen)
		restarted := &mvccWALJournal{dir: dir, certificate: cert}
		require.NoError(t, restarted.recover(t.Context(), nil))
		checkMVCCWALOrdinaryUpdate(t, restarted, p, [2][]byte{fixture.First, fixture.Second}, fixture.OriginalLen)
		return
	}
	checkMVCCWALUpdateResult(t, j, fixture.After)
}

func cutMVCCWALOrdinaryPhase(t *testing.T, dir, phase string) mvccWALPowerFixture {
	t.Helper()
	segments := strings.HasSuffix(phase, "-segments")
	if segments {
		old := wal.SegmentSizeBytes
		wal.SegmentSizeBytes = 4 << 10
		t.Cleanup(func() { wal.SegmentSizeBytes = old })
	}
	ordinaryPhase := "later-torn"
	if strings.Contains(phase, "synced") {
		ordinaryPhase = "synced"
	}
	j, p, want, originalLen := interruptMVCCWALOrdinaryUpdate(t, dir, ordinaryPhase, segments)
	return mvccWALPowerFixture{
		Initial: j.certificate.receipt, After: p.After, OriginalLen: originalLen,
		First: want[0], Second: want[1],
	}
}

func TestMVCCWALRedoRejectsChangedPreparationBeforeTouchingWAL(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))
	p, err := j.prepare(t.Context(), &raftpb.HardState{
		Term: proto.Uint64(initial.Boundary.Term + 1), Commit: proto.Uint64(initial.Boundary.Commit),
	}, nil)
	require.NoError(t, err)
	p.After.Vote = 6
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))
	require.ErrorContains(t, j.recover(t.Context(), nil), "WAL preparation authentication failed")
	boundary, _, err := readMVCCWALRecoveryBoundary(t.Context(), dir)
	require.NoError(t, err)
	require.Equal(t, initial.Boundary, boundary)
}

func TestMVCCWALReadyReusesAuthenticatedSnapshotBase(t *testing.T) {
	dir := t.TempDir()
	j, storage := openMVCCWALTestJournal(t, dir)
	before := j.current.Boundary
	index := before.Commit + 1
	state := &raftpb.HardState{Term: proto.Uint64(before.Term), Vote: proto.Uint64(before.Vote), Commit: proto.Uint64(index)}
	require.NoError(t, storage.Save(state, []*raftpb.Entry{testMVCCWALEntry(index, before.Term, "checkpoint entry")}))
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	crc, err := writeFSMSnapshotFile(&recoveryProofSnapshot{data: []byte("immutable FSM payload")}, fsmDir, index)
	require.NoError(t, err)
	require.NoError(t, storage.SaveSnap(&raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(index), Term: proto.Uint64(before.Term), ConfState: &raftpb.ConfState{Voters: []uint64{1}},
		},
		Data: encodeSnapshotToken(index, crc),
	}))
	base := j.current.Boundary.BaseDigest

	// Hide the authenticated payload to detect any attempt to reopen it.
	// A fresh recovery must still require the file.
	path := fsmSnapPath(fsmDir, index)
	require.NoError(t, os.Rename(path, path+".hidden"))
	require.NoError(t, persistReadyToWAL(storage, raft.Ready{
		Entries: []*raftpb.Entry{testMVCCWALEntry(index+1, before.Term, "new tail")},
	}))
	state.Term = proto.Uint64(before.Term + 1)
	require.NoError(t, persistReadyToWAL(storage, raft.Ready{
		HardState: state,
		Entries:   []*raftpb.Entry{testMVCCWALEntry(index+1, state.GetTerm(), "replacement tail")},
	}))
	state.Commit = proto.Uint64(index + 1)
	require.NoError(t, persistReadyToWAL(storage, raft.Ready{HardState: state}))
	require.Equal(t, base, j.current.Boundary.BaseDigest)
	require.Equal(t, index+1, j.current.Boundary.Commit)
	require.NoError(t, storage.Close())
	require.Error(t, j.recover(t.Context(), nil))
	require.NoError(t, os.Rename(path+".hidden", path))
	require.NoError(t, j.recover(t.Context(), nil))
	require.Equal(t, base, j.current.Boundary.BaseDigest)
	require.Equal(t, index+1, j.current.Boundary.Commit)
	require.Equal(t, "replacement tail", string(j.log[0].GetData()))
}

func TestMVCCWALSaveReadsAfterSync(t *testing.T) {
	for _, syncFails := range []bool{false, true} {
		name := "success"
		if syncFails {
			name = "failure"
		}
		t.Run(name, func(t *testing.T) {
			j, storage := openMVCCWALTestJournal(t, t.TempDir())
			t.Cleanup(func() { require.NoError(t, storage.Close()) })
			before := j.current.Boundary
			index := before.Commit + 1
			require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(index, before.Term, "promote on sync")}))
			receipt, committed := j.current, j.committed
			state := &raftpb.HardState{Term: proto.Uint64(before.Term + 1), Commit: proto.Uint64(index)}
			syncFailure := errors.New("injected WAL sync failure")
			writeCalled := false
			observations := 0
			j.observeReadback = func(float64) { observations++ }
			err := j.save(state, nil, func(*raftpb.HardState, []*raftpb.Entry) error {
				require.FileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
				writeCalled = true
				return nil
			}, func() error {
				require.True(t, writeCalled)
				require.Equal(t, receipt, j.current)
				// Defer the write to the sync seam so an early read would
				// observe only the prior HardState.
				require.NoError(t, storage.Storage.Save(state, nil))
				if syncFails {
					return syncFailure
				}
				return storage.Storage.Sync()
			})
			if syncFails {
				require.Zero(t, observations)
				require.ErrorIs(t, err, syncFailure)
				require.Equal(t, receipt, j.current)
				require.FileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
				require.True(t, j.pending)
				require.Equal(t, committed.boundary, j.committed.boundary)
				require.Equal(t, committed.boundary.Committed[:], j.committed.digest.Sum(nil))
				require.ErrorContains(t, storage.Save(state, nil), "unresolved preparation")
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, observations)
			require.Equal(t, state.GetTerm(), j.current.Boundary.Term)
			require.NoFileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
			require.Equal(t, committed.boundary.Committed[:], committed.digest.Sum(nil))
			full, _, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
			require.NoError(t, err)
			require.Equal(t, full, j.current.Boundary)
			require.Equal(t, full.Committed[:], j.committed.digest.Sum(nil))
		})
	}
}

func TestMVCCWALReadbackDuration(t *testing.T) {
	for _, tc := range []struct {
		name           string
		delay          time.Duration
		cancelReadback bool
	}{
		{"success", 375 * time.Millisecond, false},
		{"verification canceled", 125 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, storage := openMVCCWALTestJournal(t, t.TempDir())
			t.Cleanup(func() { require.NoError(t, storage.Close()) })
			before := j.current
			entries := []*raftpb.Entry{testMVCCWALEntry(before.Boundary.Commit+1, before.Boundary.Term, "verify")}
			p, err := j.prepare(t.Context(), nil, entries)
			require.NoError(t, err)

			synctest.Test(t, func(t *testing.T) {
				// The first context check while hashing the decoded suffix is inside readback.
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				paused := &pausedMembershipRetryContext{Context: ctx, resolved: make(chan struct{}), resume: make(chan struct{})}
				go func() {
					select {
					case <-paused.resolved:
						time.Sleep(tc.delay)
						if tc.cancelReadback {
							cancel()
						}
						close(paused.resume)
					case <-ctx.Done():
					}
				}()
				var samples []float64
				j.observeReadback = func(s float64) { samples = append(samples, s) }
				err := j.applyPreparation(paused, p, func() error {
					return storage.Storage.Save(nil, entries)
				}, func() error {
					time.Sleep(time.Second) // Sync time must stay outside the sample.
					return storage.Storage.Sync()
				})
				if tc.cancelReadback {
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, before, j.current)
					require.True(t, j.pending)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, []float64{tc.delay.Seconds()}, samples)
			})
		})
	}
}

func TestMVCCWALSaveHashesPromotedTailFromNativeReadback(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	before := j.current.Boundary
	index := before.Commit + 1
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(index, before.Term, "on disk")}))
	receipt := j.current

	// Make projection see a different retained tail while the physical prefix
	// and appended HardState still match. Confirmation must hash the decoded tail.
	j.log[len(j.log)-1] = testMVCCWALEntry(index, before.Term, "in memory")
	state := &raftpb.HardState{Term: proto.Uint64(before.Term), Vote: proto.Uint64(before.Vote), Commit: proto.Uint64(index)}
	require.ErrorContains(t, storage.Save(state, nil), "synchronized WAL differs from the authenticated preparation")
	require.Equal(t, receipt, j.current)
	require.Equal(t, receipt.Boundary.Committed[:], j.committed.digest.Sum(nil))
	require.True(t, j.pending)
}

func TestMVCCWALSaveRejectsChangedPreviousPadding(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	before := j.current
	state := &raftpb.HardState{Term: proto.Uint64(before.Boundary.Term + 1), Commit: proto.Uint64(before.Boundary.Commit)}
	observations := 0
	j.observeReadback = func(float64) { observations++ }
	err := j.save(state, nil, storage.Storage.Save, func() error {
		path := filepath.Join(j.dir, walDirName, before.Boundary.FirstSegment)
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		require.NoError(t, err)
		defer func() { require.NoError(t, file.Close()) }()
		var frame [8]byte
		_, err = file.ReadAt(frame[:], 0)
		require.NoError(t, err)
		// The first native CRC record has padding outside the record CRC.
		require.Positive(t, frame[7]&7)
		size := int64(binary.LittleEndian.Uint64(frame[:]) & ((1 << 56) - 1))
		_, err = file.WriteAt([]byte{1}, 8+size)
		require.NoError(t, err)
		return storage.Storage.Sync()
	})
	require.Equal(t, 1, observations)
	require.ErrorContains(t, err, "previous WAL bytes differ")
	require.Equal(t, before, j.current)
	require.True(t, j.pending)
}

func TestMVCCWALCommitRejectsDifferentFullHardState(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	wanted := &raftpb.HardState{
		Term: proto.Uint64(j.current.Boundary.Term + 1), Commit: proto.Uint64(j.current.Boundary.Commit),
	}
	p, err := j.prepare(t.Context(), wanted, nil)
	require.NoError(t, err)
	different := proto.CloneOf(wanted)
	different.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 30, protowire.VarintType), 1))
	require.ErrorContains(t, j.applyPreparation(t.Context(), p, func() error {
		return storage.Storage.Save(different, nil)
	}, storage.Storage.Sync), "differs from the authenticated preparation")
	require.NoError(t, storage.Close())
	require.NoError(t, j.recover(t.Context(), nil))
	require.Equal(t, p.After, j.current.Boundary.logical())
}

// Benchmark the prepare and post-Sync readback of one HardState-only save.
// Keep the raw WAL suffix fixed across iterations and snapshot sizes.
func BenchmarkMVCCWALHardStateOnly(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "FSM64B", size: 64},
		{name: "FSM16MiB", size: 16 << 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			j, storage := benchmarkMVCCWALSnapshot(b, tc.size)
			ctx := b.Context()
			before := j.current.Boundary
			state := &raftpb.HardState{Term: proto.Uint64(before.Term + 1), Commit: proto.Uint64(before.Commit + 1)}
			require.NoError(b, storage.Storage.Save(state, nil))
			require.NoError(b, storage.Sync())
			walDir := filepath.Join(j.dir, walDirName)
			require.NoError(b, syncDir(walDir))
			b.ReportAllocs()
			for b.Loop() {
				p, err := j.prepare(ctx, state, nil)
				require.NoError(b, err)
				observed, _, err := j.readSynchronizedPreparation(ctx, walDir, p)
				require.NoError(b, err)
				if observed.boundary.logical() != p.After {
					b.Fatal("synchronized WAL differs from the preparation")
				}
			}
		})
	}
}

func BenchmarkMVCCWALSaveReadback42MiB(b *testing.B) {
	history := benchmarkMVCCWALHistory()
	j, storage := benchmarkMVCCWALSnapshot(b, 64, history...)
	before := j.current.Boundary
	state := &raftpb.HardState{Term: proto.Uint64(before.Term + 1), Commit: proto.Uint64(before.Last)}
	p, err := j.prepare(b.Context(), state, nil)
	require.NoError(b, err)
	require.NoError(b, storage.Storage.Save(state, nil))
	require.NoError(b, storage.Sync())
	walDir := filepath.Join(j.dir, walDirName)
	b.ReportAllocs()
	b.SetBytes(42 << 20)
	for b.Loop() {
		observed, _, err := j.readSynchronizedPreparation(b.Context(), walDir, p)
		if err != nil || observed.boundary.logical() != p.After {
			b.Fatalf("synchronized WAL differs from the preparation: %v", err)
		}
	}
}

func BenchmarkMVCCWALSaveSynchronized42MiB(b *testing.B) {
	benchmarkSynchronizedWALSave(b, true)
}

func benchmarkSynchronizedWALSave(b *testing.B, resume bool) {
	journal, storage := benchmarkMVCCWALSnapshot(b, 64, benchmarkMVCCWALHistory()...)
	storage.mvccJournal = journal
	before := journal.current.Boundary
	term := before.Term
	b.ReportAllocs()
	for b.Loop() {
		if !resume {
			journal.committed.decoded = nil
		}
		term++
		state := &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(before.Last)}
		if err := storage.Save(state, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// Both save variants and uncommitted verification use this fixture. Changing
// its size requires a new benchmark name and an explicit CI baseline transition.
func TestBenchmarkMVCCWALHistorySize(t *testing.T) {
	history := benchmarkMVCCWALHistory()
	require.Len(t, history, (42<<20)/4096)
	for _, entry := range history {
		if len(entry.Data) != 4096 {
			t.Fatalf("benchmark history entry has %d bytes, want 4096", len(entry.Data))
		}
	}
}

func benchmarkMVCCWALHistory() []*raftpb.Entry {
	const entrySize = 4 << 10
	body := bytes.Repeat([]byte{'a'}, entrySize)
	history := make([]*raftpb.Entry, (42<<20)/entrySize)
	for i := range history {
		history[i] = &raftpb.Entry{Term: proto.Uint64(1), Index: proto.Uint64(uint64(i) + 4), Data: body}
	}
	return history
}

func benchmarkMVCCWALSnapshot(b *testing.B, size int, history ...*raftpb.Entry) (*mvccWALJournal, *nativeRaftStorage) {
	b.Helper()
	return benchmarkMVCCWALWithCommit(b, size, uint64(len(history))+2, history...)
}

func BenchmarkMVCCWALUncommitted42MiB(b *testing.B) {
	j, storage := benchmarkMVCCWALWithCommit(b, 64, 2, benchmarkMVCCWALHistory()...)
	storage.mvccJournal = j
	term := j.current.Boundary.Term
	b.ReportAllocs()
	for b.Loop() {
		term++
		require.NoError(b, storage.Save(&raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(2)}, nil))
	}
}

func benchmarkMVCCWALWithCommit(b *testing.B, size int, commit uint64, history ...*raftpb.Entry) (*mvccWALJournal, *nativeRaftStorage) {
	b.Helper()
	dir := b.TempDir()
	snapDir := filepath.Join(dir, snapDirName)
	require.NoError(b, os.Mkdir(snapDir, 0o700))
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, walDirName), []byte("benchmark"))
	require.NoError(b, err)
	storage := newNativeRaftStorage(zap.NewNop(), w, snapDir)
	b.Cleanup(func() { require.NoError(b, storage.Close()) })
	entries := []*raftpb.Entry{
		testMVCCWALEntry(1, 1, "checkpoint"),
		testMVCCWALEntry(2, 1, "committed suffix"),
		testMVCCWALEntry(3, 1, "uncommitted suffix"),
	}
	entries = append(entries, history...)

	require.NoError(b, storage.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(commit)}, entries))
	crc, err := writeFSMSnapshotFile(&recoveryProofSnapshot{data: bytes.Repeat([]byte{1}, size)}, filepath.Join(dir, fsmSnapDirName), 1)
	require.NoError(b, err)
	require.NoError(b, storage.SaveSnap(&raftpb.Snapshot{
		Metadata: testSnapshotMetadata(1, 1, []uint64{1}),
		Data:     encodeSnapshotToken(1, crc),
	}))
	require.NoError(b, storage.Sync())
	boundary, _, err := readMVCCWALRecoveryBoundary(b.Context(), dir)
	require.NoError(b, err)
	initial := mvccWALRecoveryReceipt{
		KeyID:      "benchmark",
		Binding:    mvccWALRecoveryBinding{Replica: 1, Lineage: [16]byte{1}, Generation: [16]byte{2}},
		Activation: raftengine.NewAppliedEntryIdentity(1, 1, 0, entries[0].GetData()),
		Boundary:   boundary,
	}
	initial.Tag, err = initial.tag(testMVCCReceiptKey)
	require.NoError(b, err)
	j := &mvccWALJournal{dir: dir, certificate: mvccStartupCertificate{
		keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial,
	}}
	require.NoError(b, j.initialize(b.Context()))
	require.NoError(b, j.recover(b.Context(), nil))
	return j, storage
}

func testMVCCWALEntry(index, term uint64, body string) *raftpb.Entry {
	return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(term), Data: []byte(body)}
}

// Compare the two paths in the same process with identical history and syncs.
func BenchmarkMVCCWALResumePair(b *testing.B) {
	b.Run("full", func(b *testing.B) { benchmarkSynchronizedWALSave(b, false) })
	b.Run("resume", func(b *testing.B) { benchmarkSynchronizedWALSave(b, true) })
}
