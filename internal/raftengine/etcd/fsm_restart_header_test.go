package etcd

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

const restartTestCeiling = 1_800_000_000_000

func TestRestartHeaderCurrentPebbleSkipsUnusedBody(t *testing.T) {
	dir, db := t.TempDir(), t.TempDir()
	st, err := store.NewPebbleStore(db)
	require.NoError(t, err)
	value := make([]byte, 64<<10)
	_, err = rand.Read(value)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), value, 10, 0))
	writer, ok := st.(raftengine.AppliedIndexWriter)
	require.True(t, ok)
	require.NoError(t, writer.SetDurableAppliedIndex(1))
	clock := kv.NewHLC()
	clock.SetPhysicalCeiling(restartTestCeiling)
	cfg := OpenConfig{DataDir: dir, GroupID: 7, Bootstrap: true, StateMachine: kv.NewKvFSMWithHLC(st, clock)}
	disk, err := openDiskState(cfg, []Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}})
	require.NoError(t, err)
	require.NoError(t, disk.Persist.Close())
	require.NoError(t, st.Close())

	// Flipping an unused body byte makes a full CRC pass observable. A
	// restore that consumes the payload must still reject this artifact.
	path := fsmSnapPath(filepath.Join(dir, fsmSnapDirName), 1)
	flipSnapshotByte(t, path, 8192)
	current, err := store.NewPebbleStore(db)
	require.NoError(t, err)
	defer current.Close()
	restored := kv.NewHLC()
	cfg.StateMachine = kv.NewKvFSMWithHLC(current, restored)
	cfg.Bootstrap = false
	recovered, err := openDiskState(cfg, nil)
	require.NoError(t, err)
	require.NoError(t, recovered.Persist.Close())
	require.Equal(t, uint64(1), recovered.EffectiveApplied)
	require.Equal(t, int64(restartTestCeiling), restored.PhysicalCeiling())
	got, err := current.GetAt(t.Context(), []byte("key"), 10)
	require.NoError(t, err)
	require.Equal(t, value, got)

	stale, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer stale.Close()
	cfg.StateMachine = kv.NewKvFSMWithHLC(stale, kv.NewHLC())
	_, err = openDiskState(cfg, nil)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
}

func flipSnapshotByte(t *testing.T, path string, offset int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	var b [1]byte
	_, err = f.ReadAt(b[:], offset)
	require.NoError(t, err)
	b[0] ^= 1
	_, err = f.WriteAt(b[:], offset)
	require.NoError(t, err)
}

func TestRestartHeaderRecoveredTokenAndReceivedSnapshot(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	payload := make([]byte, 8192)
	crc, path := writeFSMFileForTest(t, dir, 5, payload)
	snapshot := raftTestSnapshot(5, 2, []uint64{1}, encodeSnapshotToken(5, crc))
	key, err := restartKey(7, &snapshot)
	require.NoError(t, err)
	_, err = key.read(dir, restartRefreshHeader)
	require.NoError(t, err)
	flipSnapshotByte(t, path, 4096)
	plan := &pipelineSnapshotNormalization{
		env:      pipelineConfigurationEnvironment{groupID: 7, fsmSnapDir: dir},
		files:    &pipelineSnapshotFiles{mu: new(sync.Mutex)},
		snapshot: &snapshot, index: 5, recovered: true,
	}
	require.NoError(t, writePipelineNormalizedSnapshot(plan))
	plan.recovered = false
	require.ErrorIs(t, writePipelineNormalizedSnapshot(plan), ErrFSMSnapshotFileCRC)
	plan.snapshot.Metadata.Index = uint64Ptr(6)
	require.ErrorIs(t, writePipelineNormalizedSnapshot(plan), ErrFSMSnapshotTokenInvalid)
}

func TestRestartHeaderLocalCheckpoint(t *testing.T) {
	t.Parallel()
	for _, async := range []bool{false, true} {
		t.Run(strconv.FormatBool(async), func(t *testing.T) {
			dir := t.TempDir()
			fsmDir := filepath.Join(dir, fsmSnapDirName)
			require.NoError(t, prepareDataDirs(dir, filepath.Join(dir, snapDirName), fsmDir))
			payload := make([]byte, 8192)
			snap := &testSnapshot{data: payload}
			selected := raftTestSnapshot(2, 3, []uint64{1}, nil)
			if async {
				e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
				e.groupID, e.dataDir, e.fsmSnapDir = 7, dir, fsmDir
				plan, err := e.newPipelineSnapshotPlan(nil)
				require.NoError(t, err)
				t.Cleanup(func() { e.retirePipelineSnapshot(plan) })
				plan.snapshot = &selected
				plan.lease.snapshot = snap
				require.NoError(t, writePipelineCheckpoint(plan))
			} else {
				storage := etcdraft.NewMemoryStorage()
				base := raftTestSnapshot(1, 1, []uint64{1}, nil)
				require.NoError(t, storage.ApplySnapshot(&base))
				require.NoError(t, storage.Append(entryPointers([]raftpb.Entry{testEntry(2, 3, nil)})))
				e := &Engine{groupID: 7, dataDir: dir, fsmSnapDir: fsmDir, storage: storage, persist: mockstorage.NewStorageRecorder(""), fsm: &testStateMachine{}}
				require.NoError(t, e.writeAndPublishLocalSnapshot(t.Context(), snapshotRequest{index: 2, snapshot: snap}))
				got, err := storage.Snapshot()
				require.NoError(t, err)
				selected = *got
			}
			flipSnapshotByte(t, fsmSnapPath(fsmDir, 2), 4096)
			key, err := restartKey(7, &selected)
			require.NoError(t, err)
			_, err = key.read(fsmDir, restartCheckHeader)
			require.NoError(t, err, "the first restart after checkpoint creation should skip the body")
		})
	}
}

func TestRestartHeaderEncryptionGuards(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, prepareDataDirs(dir, filepath.Join(dir, snapDirName), fsmDir))
	// The V2 length covers the ceiling, cutover and checkpoint extension.
	payload := make([]byte, 8192)
	copy(payload, "EKVTHLC2")
	binary.BigEndian.PutUint16(payload[8:], 64)
	binary.BigEndian.PutUint64(payload[10:], restartTestCeiling)
	binary.BigEndian.PutUint64(payload[18:], 1)
	copy(payload[26:], "EKVENCP1")
	binary.BigEndian.PutUint64(payload[34:], 1)
	payload[42] = 42
	crc, path := writeFSMFileForTest(t, fsmDir, 1, payload)
	state := bootstrapStateForPeers([]Peer{{NodeID: 1}}, encodeSnapshotToken(1, crc))
	disk, err := persistBootState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), fsmDir, nil, state)
	require.NoError(t, err)
	defer disk.Persist.Close()
	engine := &Engine{storage: disk.Storage, fsmSnapDir: fsmDir, groupID: 7}
	key, err := restartKey(engine.groupID, &state.Snapshot)
	require.NoError(t, err)
	_, err = key.read(fsmDir, restartRefreshHeader)
	require.NoError(t, err)
	flipSnapshotByte(t, path, 4096)
	check := func(r io.Reader) {
		t.Helper()
		ceiling, cutover, cp, err := kv.ReadSnapshotHeaderWithCheckpoint(bufio.NewReader(r))
		require.NoError(t, err)
		require.Equal(t, uint64(restartTestCeiling), ceiling)
		require.Equal(t, uint64(1), cutover)
		require.Equal(t, uint64(1), cp.Index)
		require.Equal(t, byte(42), cp.State[0])
	}
	for _, marker := range []string{externalRestoreOriginFile, filepath.Join("fsm.db", "ELASTICKV-RAFT-SNAPSHOT-GENERATION")} {
		t.Run(marker, func(t *testing.T) {
			path := filepath.Join(dir, marker)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
			require.NoError(t, os.WriteFile(path, []byte("pending recovery"), 0o600))
			recordPath := filepath.Join(fsmDir, restartHeaderFile)
			record, err := os.ReadFile(recordPath)
			require.NoError(t, err)
			_, _, err = ReadNewestFSMSnapshotHeader(dir, engine.groupID, 1)
			require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
			after, err := os.ReadFile(recordPath)
			require.NoError(t, err)
			require.Equal(t, record, after)
			markerBytes, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, []byte("pending recovery"), markerBytes)
			require.NoError(t, os.Remove(path))
		})
	}
	prefix, present, err := ReadNewestFSMSnapshotHeader(dir, engine.groupID, 1)
	require.NoError(t, err)
	require.True(t, present)
	check(bytes.NewReader(prefix))
	// A WAL tail permits Pebble to be ahead of the snapshot, but never
	// ahead of the commit. The unused body is still corrupt here.
	hard := &raftpb.HardState{Term: uint64Ptr(1), Commit: uint64Ptr(2)}
	require.NoError(t, disk.Persist.Save(hard, entryPointers([]raftpb.Entry{testEntry(2, 1, nil)})))
	require.NoError(t, disk.Persist.Sync())
	_, _, err = ReadNewestFSMSnapshotHeader(dir, engine.groupID, 2)
	require.NoError(t, err)
	_, _, err = ReadNewestFSMSnapshotHeader(dir, engine.groupID, 3)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	r, index, err := engine.EncryptionSnapshotHeader()
	require.NoError(t, err)
	defer r.Close()
	require.Equal(t, uint64(1), index)
	check(r)
	_, _, err = engine.EncryptionSnapshot()
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	_, _, err = OpenNewestFSMSnapshotPayload(dir)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	_, _, err = ReadNewestFSMSnapshotHeader(dir, 8, 1)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	flipSnapshotByte(t, path, 42)
	_, _, err = engine.EncryptionSnapshotHeader()
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
	_, _, err = ReadNewestFSMSnapshotHeader(dir, engine.groupID, 1)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
}

func checkRestartBytes(t *testing.T, key restartHeaderKey, dir string, mode restartReadMode, hit bool) {
	t.Helper()
	file, err := os.Open(fsmSnapPath(dir, key.token.Index))
	require.NoError(t, err)
	defer file.Close()
	info, err := file.Stat()
	require.NoError(t, err)
	counter := &restartByteCounter{ReaderAt: file}
	prefix, err := key.verify(counter, info.Size(), dir, mode)
	require.NoError(t, err)
	require.Len(t, prefix, int(min(info.Size()-fsmFooterSize, restartPrefixLimit)))
	want := info.Size()
	if hit {
		want = min(want, restartPrefixLimit+fsmFooterSize)
	}
	require.Equal(t, want, counter.total)
}

func TestRestartHeaderRecordFallback(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"missing", "short", "extra", "corrupt", "group", "term", "index", "length", "checksum"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			payload := make([]byte, 8192)
			crc, path := writeFSMFileForTest(t, dir, 5, payload)
			selected := raftTestSnapshot(5, 2, []uint64{1}, encodeSnapshotToken(5, crc))
			key, err := restartKey(7, &selected)
			require.NoError(t, err)
			writeMismatchedRestartRecord(t, dir, name, key, payload)

			checkRestartBytes(t, key, dir, restartCheckHeader, false)
			flipSnapshotByte(t, path, 4096)
			_, err = key.read(dir, restartRefreshHeader)
			require.ErrorIs(t, err, ErrFSMSnapshotFileCRC, "a read-only probe must not repair the record")
			flipSnapshotByte(t, path, 4096)
			checkRestartBytes(t, key, dir, restartRefreshHeader, false)
			checkRestartBytes(t, key, dir, restartCheckHeader, true)
		})
	}
}

func TestRestartHeaderEnvelope(t *testing.T) {
	t.Parallel()
	for _, size := range []int{0, 16, restartPrefixLimit, restartPrefixLimit + 1} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			dir := t.TempDir()
			crc, path := writeFSMFileForTest(t, dir, 5, make([]byte, size))
			selected := raftTestSnapshot(5, 2, []uint64{1}, encodeSnapshotToken(5, crc))
			key, err := restartKey(7, &selected)
			require.NoError(t, err)
			checkRestartBytes(t, key, dir, restartRefreshHeader, false)
			checkRestartBytes(t, key, dir, restartCheckHeader, true)
			flipSnapshotByte(t, path, int64(size))
			_, err = key.read(dir, restartRefreshHeader)
			require.ErrorIs(t, err, ErrFSMSnapshotTokenCRC)
			require.NoError(t, os.Truncate(path, fsmFooterSize-1))
			_, err = key.read(dir, restartRefreshHeader)
			require.ErrorIs(t, err, ErrFSMSnapshotTooSmall)
			require.NoError(t, os.Remove(path))
			_, err = key.read(dir, restartRefreshHeader)
			require.ErrorIs(t, err, ErrFSMSnapshotNotFound)
		})
	}
}

func writeMismatchedRestartRecord(t *testing.T, dir, name string, key restartHeaderKey, payload []byte) {
	t.Helper()
	other, size := key, uint64(len(payload))
	switch name {
	case "group":
		other.groupID++
	case "term":
		other.term++
	case "index":
		other.token.Index++
	case "checksum":
		other.token.CRC32C++
	case "length":
		size++
	}
	digest := other.digest(size, payload[:restartPrefixLimit])
	data := digest[:]
	switch name {
	case "short":
		data = data[:len(data)-1]
	case "extra":
		data = append(data, 0)
	case "corrupt":
		data[0] ^= 1
	}
	if name != "missing" {
		require.NoError(t, writeAndSyncFile(filepath.Join(dir, restartHeaderFile), data))
	}
}

func TestRestartHeaderPreflightRejectsNonzeroStalePebble(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, prepareDataDirs(dir, filepath.Join(dir, snapDirName), fsmDir))
	crc, path := writeFSMFileForTest(t, fsmDir, 2, make([]byte, 8192))
	state := bootstrapStateForPeers([]Peer{{NodeID: 1}}, encodeSnapshotToken(2, crc))
	state.Snapshot.Metadata.Index = uint64Ptr(2)
	state.HardState.Commit = uint64Ptr(2)
	disk, err := persistBootState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), fsmDir, nil, state)
	require.NoError(t, err)
	defer disk.Persist.Close()
	key, err := restartKey(7, &state.Snapshot)
	require.NoError(t, err)
	_, err = key.read(fsmDir, restartRefreshHeader)
	require.NoError(t, err)
	flipSnapshotByte(t, path, 4096)
	_, present, err := ReadNewestFSMSnapshotHeader(dir, 7, 2)
	require.NoError(t, err)
	require.True(t, present)
	_, _, err = ReadNewestFSMSnapshotHeader(dir, 7, 1)
	require.ErrorIs(t, err, ErrFSMSnapshotFileCRC)
}
