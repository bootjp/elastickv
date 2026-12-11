package etcd

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

// --- Token encode/decode tests ---

func TestTokenRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		index  uint64
		crc32c uint32
	}{
		{"zero", 0, 0},
		{"maxUint64", math.MaxUint64, math.MaxUint32},
		{"typical", 12345678, 0xDEADBEEF},
		{"indexOnly", 100, 0},
		{"crcOnly", 0, 42},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded := encodeSnapshotToken(tc.index, tc.crc32c)
			require.Len(t, encoded, snapshotTokenSize)

			tok, err := decodeSnapshotToken(encoded)
			require.NoError(t, err)
			require.Equal(t, tc.index, tok.Index)
			require.Equal(t, tc.crc32c, tok.CRC32C)
		})
	}
}

func TestTokenMagicRejection(t *testing.T) {
	t.Parallel()
	// isSnapshotToken returns false for non-EKVT prefixes.
	require.False(t, isSnapshotToken(nil))
	require.False(t, isSnapshotToken([]byte{}))
	require.False(t, isSnapshotToken([]byte{0, 1, 2, 3}))
	require.False(t, isSnapshotToken([]byte("EKVR"))) // different magic
	require.False(t, isSnapshotToken([]byte("EKVM")))
	require.False(t, isSnapshotToken([]byte("EKVW")))

	// Pebble magic prefix should not be recognised as a token.
	require.False(t, isSnapshotToken([]byte("EKVPBBL1")))

	// A valid EKVT token should be recognised.
	token := encodeSnapshotToken(1, 0)
	require.True(t, isSnapshotToken(token))

	// decodeSnapshotToken rejects wrong lengths (0–16).
	for l := 0; l < snapshotTokenSize; l++ {
		_, err := decodeSnapshotToken(make([]byte, l))
		require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid,
			"expected ErrFSMSnapshotTokenInvalid for length %d", l)
	}

	// decodeSnapshotToken rejects wrong magic.
	bad := encodeSnapshotToken(1, 0)
	bad[0] = 'X'
	_, err := decodeSnapshotToken(bad)
	require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
}

// --- CRC writer tests ---

func TestCRCWriterMatchesStdlib(t *testing.T) {
	t.Parallel()
	data := []byte("hello world, this is a test payload")
	expected := crc32.Checksum(data, crc32cTable)

	// Full write.
	var buf bytes.Buffer
	w := newCRC32CWriter(&buf)
	_, err := w.Write(data)
	require.NoError(t, err)
	require.Equal(t, expected, w.Sum32())

	// Incremental writes must accumulate correctly.
	var buf2 bytes.Buffer
	w2 := newCRC32CWriter(&buf2)
	for _, b := range data {
		_, err := w2.Write([]byte{b})
		require.NoError(t, err)
	}
	require.Equal(t, expected, w2.Sum32())

	// Both should produce the same checksum as the stdlib.
	require.Equal(t, w.Sum32(), w2.Sum32())
}

// --- Helper to write a valid .fsm file for testing ---

func writeFSMFileForTest(t *testing.T, dir string, index uint64, payload []byte) (uint32, string) {
	t.Helper()
	path := fsmSnapPath(dir, index)
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	h := crc32.New(crc32cTable)
	w := io.MultiWriter(f, h)
	_, err = w.Write(payload)
	require.NoError(t, err)

	checksum := h.Sum32()
	err = binary.Write(f, binary.BigEndian, checksum)
	require.NoError(t, err)
	return checksum, path
}

// dummyFSM is a state machine that records the bytes it restores.
type dummyFSM struct {
	restored []byte
}

func (d *dummyFSM) Apply(_ []byte) any { return nil }
func (d *dummyFSM) Restore(r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	d.restored = data
	return nil
}
func (d *dummyFSM) Snapshot() (Snapshot, error) {
	return &testSnapshot{data: d.restored}, nil
}

// --- openAndRestoreFSMSnapshot tests ---

func TestOpenAndRestoreFSMSnapshotGoodFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("some FSM state data here")
	crc, _ := writeFSMFileForTest(t, dir, 42, payload)

	fsm := &dummyFSM{}
	err := openAndRestoreFSMSnapshot(fsm, fsmSnapPath(dir, 42), 42, crc)
	require.NoError(t, err)
	require.Equal(t, payload, fsm.restored)
}

func TestOpenAndRestoreFSMSnapshotBadFooter(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("good payload bytes here")
	_, path := writeFSMFileForTest(t, dir, 10, payload)

	// Corrupt the last byte of the footer.
	info, err := os.Stat(path)
	require.NoError(t, err)
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	require.NoError(t, err)
	_, err = f.Seek(info.Size()-1, io.SeekStart)
	require.NoError(t, err)
	_, err = f.Write([]byte{0xFF})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Read the now-corrupted footer to pass as tokenCRC so the pre-check passes.
	f2, err := os.Open(path)
	require.NoError(t, err)
	_, err = f2.Seek(info.Size()-4, io.SeekStart)
	require.NoError(t, err)
	var storedCRC uint32
	require.NoError(t, binary.Read(f2, binary.BigEndian, &storedCRC))
	require.NoError(t, f2.Close())

	fsm := &dummyFSM{}
	err = openAndRestoreFSMSnapshot(fsm, path, 10, storedCRC)
	// The computed CRC won't match the footer bytes because the footer itself
	// was corrupted — ErrFSMSnapshotFileCRC expected.
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	require.Nil(t, fsm.restored)
}

func TestOpenAndRestoreFSMSnapshotTokenMismatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("good payload")
	crc, _ := writeFSMFileForTest(t, dir, 7, payload)

	fsm := &dummyFSM{}
	wrongCRC := crc ^ 0xFFFFFFFF // flip all bits
	err := openAndRestoreFSMSnapshot(fsm, fsmSnapPath(dir, 7), 7, wrongCRC)
	require.ErrorIs(t, err, ErrFSMSnapshotTokenCRC)
	// FSM should NOT have been restored.
	require.Nil(t, fsm.restored)
}

func TestOpenAndRestoreFSMSnapshotTooSmall(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Write a file with fewer than fsmFooterSize (4) bytes.
	path := fsmSnapPath(dir, 99)
	require.NoError(t, os.WriteFile(path, []byte{0x01, 0x02, 0x03}, 0o600))

	fsm := &dummyFSM{}
	err := openAndRestoreFSMSnapshot(fsm, path, 99, 0)
	require.ErrorIs(t, err, ErrFSMSnapshotTooSmall)
}

func TestStripFooterReaderBoundary(t *testing.T) {
	t.Parallel()
	// Verify that io.LimitReader(file, payloadSize) exposes exactly the payload
	// bytes and that the CRC accumulator covers the full payload.
	dir := t.TempDir()
	payload := []byte("exact boundary test")
	crc, path := writeFSMFileForTest(t, dir, 1, payload)

	info, err := os.Stat(path)
	require.NoError(t, err)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	payloadSize := info.Size() - 4
	h := crc32.New(crc32cTable)
	tee := io.TeeReader(io.LimitReader(f, payloadSize), h)
	got, err := io.ReadAll(tee)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.Equal(t, crc, h.Sum32())

	// The next read from f must be the 4-byte footer.
	var footer uint32
	require.NoError(t, binary.Read(f, binary.BigEndian, &footer))
	require.Equal(t, crc, footer)
}

// --- Crash safety and startup cleanup tests ---

func TestCrashAfterTmpBeforeRename(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()

	// Simulate a .fsm.tmp orphan left by a crash.
	tmpPath := filepath.Join(fsmSnapDir, "crashtest.fsm.tmp")
	require.NoError(t, os.WriteFile(tmpPath, []byte("partial"), 0o600))

	// cleanupStaleFSMSnaps should remove the orphan; no .fsm file should exist.
	require.NoError(t, cleanupStaleFSMSnaps(snapDir, fsmSnapDir, false))

	// Orphan removed.
	_, err := os.Stat(tmpPath)
	require.True(t, os.IsNotExist(err))

	// No .fsm file was promoted.
	entries, err := os.ReadDir(fsmSnapDir)
	require.NoError(t, err)
	for _, e := range entries {
		require.NotEqual(t, ".fsm", filepath.Ext(e.Name()))
	}
}

func TestCleanupStaleFSMSnapsIndexBased(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()

	// Create a .fsm file with index 42 but no corresponding .snap token.
	payload := []byte("valid fsm data here 1234")
	crc, _ := writeFSMFileForTest(t, fsmSnapDir, 42, payload)
	require.NotZero(t, crc)

	// cleanupStaleFSMSnaps should remove it because there's no matching .snap.
	require.NoError(t, cleanupStaleFSMSnaps(snapDir, fsmSnapDir, false))

	_, err := os.Stat(fsmSnapPath(fsmSnapDir, 42))
	require.True(t, os.IsNotExist(err))
}

func TestSnapSavedOnlyAfterRename(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Create a snapshot that writes to a file; if WriteTo fails, no final .fsm
	// should be committed.
	errSnap := &failingSnapshot{err: io.ErrUnexpectedEOF}
	_, err := writeFSMSnapshotFile(errSnap, dir, 5)
	require.Error(t, err)

	// No .fsm file should exist.
	entries, err2 := os.ReadDir(dir)
	require.NoError(t, err2)
	for _, e := range entries {
		require.NotEqual(t, ".fsm", filepath.Ext(e.Name()),
			"unexpected .fsm file: %s", e.Name())
	}
}

// failingSnapshot is a Snapshot that always fails WriteTo.
type failingSnapshot struct {
	err error
}

func (e *failingSnapshot) WriteTo(_ io.Writer) (int64, error) { return 0, e.err }
func (e *failingSnapshot) Close() error                       { return nil }

func TestPurgeOldSnapshotFilesOrdering(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()

	// Create 5 snap+fsm pairs.
	for i := uint64(1); i <= 5; i++ {
		createSnapFile(t, snapDir, i*1000)
		payload := []byte("payload")
		writeFSMFileForTest(t, fsmSnapDir, i*1000, payload)
	}

	require.NoError(t, purgeOldSnapshotFiles(snapDir, fsmSnapDir))

	// After purge, only the newest 3 pairs should remain.
	snapEntries, err := os.ReadDir(snapDir)
	require.NoError(t, err)
	var snaps []string
	for _, e := range snapEntries {
		if filepath.Ext(e.Name()) == ".snap" {
			snaps = append(snaps, e.Name())
		}
	}
	require.Len(t, snaps, 3)

	fsmEntries, err := os.ReadDir(fsmSnapDir)
	require.NoError(t, err)
	var fsms []string
	for _, e := range fsmEntries {
		if filepath.Ext(e.Name()) == ".fsm" {
			fsms = append(fsms, e.Name())
		}
	}
	require.Len(t, fsms, 3)
}

func TestPrepareFSMSnapshotWriteKeepsNewestRestorablePair(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	for _, index := range []uint64{100, 200} {
		crc, _ := writeFSMFileForTest(t, fsmSnapDir, index, payload)
		createTokenSnapFileWithTerm(t, snapDir, 1, index, crc)
	}
	createTokenSnapFileWithTerm(t, snapDir, 1, 300, 0x12345678)
	require.NoError(t, os.WriteFile(fsmSnapPath(fsmSnapDir, 300), []byte{0x01, 0x02}, 0o600))
	createTokenSnapFileWithTerm(t, snapDir, 1, 350, 0x87654321)
	writeFSMFileForTest(t, fsmSnapDir, 150, payload)
	writeFSMFileForTest(t, fsmSnapDir, 250, payload)
	writeFSMFileForTest(t, fsmSnapDir, 500, payload)
	require.NoError(t, os.WriteFile(filepath.Join(fsmSnapDir, "leftover.fsm.tmp"), []byte("tmp"), 0o600))

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 400))

	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-00000000000000c8.snap"))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-000000000000012c.snap"))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-000000000000015e.snap"))

	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 100))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 150))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 200))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 250))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 300))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 350))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 500))
	require.FileExists(t, filepath.Join(fsmSnapDir, "leftover.fsm.tmp"))
}

func TestPrepareFSMSnapshotWriteRejectsFooterOnlyRestorablePair(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()

	crc100, _ := writeFSMFileForTest(t, fsmSnapDir, 100, []byte("valid previous snapshot"))
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc100)

	tokenCRC := crc32.Checksum([]byte("valid newer snapshot"), crc32cTable)
	f, err := os.Create(fsmSnapPath(fsmSnapDir, 200))
	require.NoError(t, err)
	_, err = f.Write([]byte("corrupted newer snapshot"))
	require.NoError(t, err)
	require.NoError(t, binary.Write(f, binary.BigEndian, tokenCRC))
	require.NoError(t, f.Close())
	createTokenSnapFileWithTerm(t, snapDir, 1, 200, tokenCRC)

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 300))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-00000000000000c8.snap"))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 200))
}

func TestPrepareFSMSnapshotWriteKeepsWALValidFallbackPair(t *testing.T) {
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	crc100, _ := writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc100)
	crc200, _ := writeFSMFileForTest(t, fsmSnapDir, 200, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 200, crc200)

	oldPrewriteWALSnapshotIndexes := prewriteWALSnapshotIndexes
	prewriteWALSnapshotIndexes = func(string) (map[walSnapshotKey]bool, error) {
		return map[walSnapshotKey]bool{{term: 1, index: 100}: true}, nil
	}
	t.Cleanup(func() {
		prewriteWALSnapshotIndexes = oldPrewriteWALSnapshotIndexes
	})

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 300))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-00000000000000c8.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 200))
}

func TestPrepareFSMSnapshotWriteAfterReceivedInlineCut(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	e := f.e
	e.rawNode = mustRawNode(t, e.storage, 1)
	e.raftCutoverIndex = orInertCutover(nil)
	crc, path := writeFSMFileForTest(t, e.fsmSnapDir, 5, receivedValuePayload(t))
	token := raftTestSnapshot(5, 2, []uint64{1, 2, 3}, encodeSnapshotToken(5, crc))
	for _, snapshot := range []*raftpb.Snapshot{&token, f.snapshot} {
		e.handleStep(raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(2), Snapshot: snapshot})
		require.NoError(t, e.Err())
		require.Equal(t, snapshot.GetMetadata().GetIndex(), e.applied)
	}
	require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
	snapDir := filepath.Join(e.dataDir, snapDirName)
	require.NoError(t, prepareFSMSnapshotWrite(snapDir, e.fsmSnapDir, 11))
	require.FileExists(t, path)
	require.FileExists(t, filepath.Join(snapDir, "0000000000000002-0000000000000005.snap"))
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.EqualValues(t, 10, p.SnapshotIndex())
	require.Equal(t, f.snapshot.Data, p.selected.snapshot.Data)
}

func TestPrepareFSMSnapshotWriteRejectsMisnamedDescriptor(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	snapDir := filepath.Join(f.cfg.DataDir, snapDirName)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	f.stop(t)
	old := filepath.Join(snapDir, "0000000000000001-0000000000000001.snap")
	candidate := filepath.Join(snapDir, "0000000000000002-000000000000000a.snap")
	b, err := os.ReadFile(old)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(candidate, b, 0600))
	_, uncertain := writeFSMFileForTest(t, f.e.fsmSnapDir, 9, []byte("unclassified"))
	for range 2 {
		require.ErrorIs(t, prepareFSMSnapshotWrite(snapDir, f.e.fsmSnapDir, 11), ErrFSMSnapshotTokenInvalid)
		got, err := os.ReadFile(candidate)
		require.NoError(t, err)
		require.Equal(t, b, got)
		require.FileExists(t, old)
		require.FileExists(t, uncertain)
	}
}

func TestPrepareFSMSnapshotWriteKeepsWALTermMatchingFallbackPair(t *testing.T) {
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	crc, _ := writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc)
	createTokenSnapFileWithTerm(t, snapDir, 2, 100, crc)

	oldPrewriteWALSnapshotIndexes := prewriteWALSnapshotIndexes
	prewriteWALSnapshotIndexes = func(string) (map[walSnapshotKey]bool, error) {
		return map[walSnapshotKey]bool{{term: 1, index: 100}: true}, nil
	}
	t.Cleanup(func() {
		prewriteWALSnapshotIndexes = oldPrewriteWALSnapshotIndexes
	})

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 200))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000002-0000000000000064.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
}

func TestPrepareFSMSnapshotWriteKeepsTokenMatchingFallbackPair(t *testing.T) {
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	crc, _ := writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc)
	createTokenSnapFileWithTerm(t, snapDir, 2, 100, crc^0xffffffff)

	oldPrewriteWALSnapshotIndexes := prewriteWALSnapshotIndexes
	prewriteWALSnapshotIndexes = func(string) (map[walSnapshotKey]bool, error) {
		return map[walSnapshotKey]bool{
			{term: 1, index: 100}: true,
			{term: 2, index: 100}: true,
		}, nil
	}
	t.Cleanup(func() {
		prewriteWALSnapshotIndexes = oldPrewriteWALSnapshotIndexes
	})

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 200))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000002-0000000000000064.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
}

func TestPrewriteRestorableCheckUsesSnapshotFooterOnly(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	crc, path := writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc)

	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("X"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	entries, err := os.ReadDir(snapDir)
	require.NoError(t, err)
	candidates, err := collectPrewriteSnapCandidates(entries, snapDir, fsmSnapDir, 101, nil)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.True(t, candidates[0].restorable)
	require.ErrorIs(t, verifyFSMSnapshotFile(path, crc), ErrFSMSnapshotFileCRC)
}

func TestPrepareFSMSnapshotWriteVerifiesRetainedFooterOnlyFallbackBeforePruning(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()

	crc100, _ := writeFSMFileForTest(t, fsmSnapDir, 100, []byte("valid fallback"))
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc100)
	crc200, path200 := writeFSMFileForTest(t, fsmSnapDir, 200, []byte("corrupt newest fallback"))
	createTokenSnapFileWithTerm(t, snapDir, 1, 200, crc200)

	f, err := os.OpenFile(path200, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("X"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 300))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
	require.NoFileExists(t, filepath.Join(snapDir, "0000000000000001-00000000000000c8.snap"))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 200))
}

func TestPrepareFSMSnapshotWriteKeepsWALValidAndRestorableFallbacksWhenWALValidCandidateIsBroken(t *testing.T) {
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	crc, _ := writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	createTokenSnapFileWithTerm(t, snapDir, 1, 100, crc)
	createTokenSnapFileWithTerm(t, snapDir, 1, 200, 0x12345678)

	oldPrewriteWALSnapshotIndexes := prewriteWALSnapshotIndexes
	prewriteWALSnapshotIndexes = func(string) (map[walSnapshotKey]bool, error) {
		return map[walSnapshotKey]bool{{term: 1, index: 200}: true}, nil
	}
	t.Cleanup(func() {
		prewriteWALSnapshotIndexes = oldPrewriteWALSnapshotIndexes
	})

	require.NoError(t, prepareFSMSnapshotWrite(snapDir, fsmSnapDir, 300))

	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-0000000000000064.snap"))
	require.FileExists(t, filepath.Join(snapDir, "0000000000000001-00000000000000c8.snap"))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 100))
}

func TestPrepareFSMSnapshotWriteRemovesOrphansWithoutRetainedSnapshot(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	writeFSMFileForTest(t, fsmSnapDir, 100, payload)
	writeFSMFileForTest(t, fsmSnapDir, 200, payload)

	protected := map[uint64]bool{200: true}
	require.NoError(t, prepareFSMSnapshotWriteProtected(snapDir, fsmSnapDir, 300, protected))

	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 100))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 200))
}

func createTokenSnapFileWithTerm(t *testing.T, dir string, term uint64, index uint64, crc32c uint32) {
	t.Helper()
	snapshot := raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{Term: uint64Ptr(term), Index: uint64Ptr(index)},
		Data:     encodeSnapshotToken(index, crc32c),
	}
	require.NoError(t, etcdsnap.New(zap.NewNop(), dir).SaveSnap(&snapshot))
}

func TestPrepareFSMSnapshotWritePreservesProtectedReceivedFSM(t *testing.T) {
	t.Parallel()
	snapDir := t.TempDir()
	fsmSnapDir := t.TempDir()
	payload := []byte("payload")

	createSnapFile(t, snapDir, 200)
	writeFSMFileForTest(t, fsmSnapDir, 200, payload)
	writeFSMFileForTest(t, fsmSnapDir, 250, payload)
	writeFSMFileForTest(t, fsmSnapDir, 300, payload)

	protected := map[uint64]bool{300: true}
	require.NoError(t, prepareFSMSnapshotWriteProtected(snapDir, fsmSnapDir, 400, protected))

	require.FileExists(t, fsmSnapPath(fsmSnapDir, 200))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 250))
	require.FileExists(t, fsmSnapPath(fsmSnapDir, 300))

	require.NoError(t, prepareFSMSnapshotWriteProtected(snapDir, fsmSnapDir, 400, nil))
	require.NoFileExists(t, fsmSnapPath(fsmSnapDir, 300))
}

// --- writeFSMSnapshotFile integration ---

func TestWriteFSMSnapshotFileRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("round-trip FSM state data 12345678")
	snap := &testSnapshot{data: payload}

	crc, err := writeFSMSnapshotFile(snap, dir, 100)
	require.NoError(t, err)
	require.NotZero(t, crc)

	// The final .fsm file must exist.
	path := fsmSnapPath(dir, 100)
	info, statErr := os.Stat(path)
	require.NoError(t, statErr)
	require.Equal(t, int64(len(payload)+4), info.Size())

	// openAndRestoreFSMSnapshot must recover the original payload.
	fsm := &dummyFSM{}
	require.NoError(t, openAndRestoreFSMSnapshot(fsm, path, 100, crc))
	require.Equal(t, payload, fsm.restored)
}

func TestFsmSnapPath(t *testing.T) {
	t.Parallel()
	path := fsmSnapPath("/data/fsm-snap", 0x1234ABCD)
	require.Equal(t, "/data/fsm-snap/000000001234abcd.fsm", path)
}

func TestParseSnapFileIndex(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint64(0x60), parseSnapFileIndex("0000000000000001-0000000000000060.snap"))
	require.Equal(t, uint64(0), parseSnapFileIndex("badname.snap"))
	require.Equal(t, uint64(0), parseSnapFileIndex("nohyphen.snap"))
}

// --- readFSMSnapshotPayload tests ---

func TestReadFSMSnapshotPayloadGoodFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("read payload test data here")
	crc, path := writeFSMFileForTest(t, dir, 5, payload)
	require.NotZero(t, crc)

	got, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestReadFSMSnapshotPayloadBadCRC(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("good payload data")
	_, path := writeFSMFileForTest(t, dir, 6, payload)

	// Corrupt the first byte of the payload.
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte{0xFF})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	_, err = readFSMSnapshotPayload(path)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
}

func TestReadFSMSnapshotPayloadTooSmall(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := fsmSnapPath(dir, 7)
	require.NoError(t, os.WriteFile(path, []byte{0x01, 0x02, 0x03}, 0o600))

	_, err := readFSMSnapshotPayload(path)
	require.ErrorIs(t, err, ErrFSMSnapshotTooSmall)
}

func TestReadFSMSnapshotPayloadFileNotFound(t *testing.T) {
	t.Parallel()
	_, err := readFSMSnapshotPayload("/nonexistent/path/snapshot.fsm")
	require.Error(t, err)
}

// --- verifyFSMSnapshotFile tests ---

func TestVerifyFSMSnapshotFileGood(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("verify test payload data")
	crc, path := writeFSMFileForTest(t, dir, 10, payload)

	// tokenCRC=0 skips token comparison (startup orphan check mode).
	require.NoError(t, verifyFSMSnapshotFile(path, 0))
	// tokenCRC matching the footer: full verification.
	require.NoError(t, verifyFSMSnapshotFile(path, crc))
}

func TestComputeFSMSnapshotPayloadCRCShortRead(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte{0xa5}, fsmSnapshotCRCReadBufferSize+1)
	crc, path := writeFSMFileForTest(t, t.TempDir(), 10, payload)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	fileSize := int64(len(payload)) + fsmFooterSize
	computed, err := computeFSMSnapshotPayloadCRC(f, fileSize)
	require.NoError(t, err)
	require.Equal(t, crc, computed)

	_, err = computeFSMSnapshotPayloadCRC(f, fileSize+fsmFooterSize+1)
	require.ErrorIs(t, err, io.EOF)
}

func TestVerifyFSMSnapshotFileTokenMismatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("verify token mismatch payload")
	crc, path := writeFSMFileForTest(t, dir, 11, payload)

	wrongCRC := crc ^ 0xFFFFFFFF
	err := verifyFSMSnapshotFile(path, wrongCRC)
	require.ErrorIs(t, err, ErrFSMSnapshotTokenCRC)
}

func TestVerifyFSMSnapshotFileBadFooter(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := []byte("verify bad footer payload data")
	_, path := writeFSMFileForTest(t, dir, 12, payload)

	// Corrupt one byte of the payload so the computed CRC differs from the footer.
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte{0xFF})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	err = verifyFSMSnapshotFile(path, 0)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
}

func TestVerifyFSMSnapshotFileTooSmall(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := fsmSnapPath(dir, 13)
	require.NoError(t, os.WriteFile(path, []byte{0x01, 0x02}, 0o600))

	err := verifyFSMSnapshotFile(path, 0)
	require.ErrorIs(t, err, ErrFSMSnapshotTooSmall)
}

func TestVerifyFSMSnapshotFileNotFound(t *testing.T) {
	t.Parallel()
	err := verifyFSMSnapshotFile("/nonexistent/path/42.fsm", 0)
	require.ErrorIs(t, err, ErrFSMSnapshotNotFound)
}

func TestWriteFSMSnapshotFileEmptyPayload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// An empty snapshot writes only the 4-byte CRC footer.
	snap := &testSnapshot{data: []byte{}}

	crc, err := writeFSMSnapshotFile(snap, dir, 200)
	require.NoError(t, err)
	// Empty payload: crc32c("") == 0x00000000, which is a valid (zero) checksum.
	_ = crc // zero is allowed for empty input

	path := fsmSnapPath(dir, 200)
	info, statErr := os.Stat(path)
	require.NoError(t, statErr)
	require.Equal(t, int64(4), info.Size()) // only the footer
}
