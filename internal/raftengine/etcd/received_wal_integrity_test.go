package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestReceivedWALDescriptorWireCompatibility(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, snapDirName)
	require.NoError(t, os.Mkdir(dir, 0700))
	old := raftTestSnapshot(7, 2, []uint64{1, 3}, []byte("superseded"))
	raw, err := proto.Marshal(&old)
	require.NoError(t, err)
	raw = protowire.AppendBytes(protowire.AppendTag(raw, 2, protowire.BytesType), nil)
	raw = protowire.AppendBytes(protowire.AppendTag(raw, 1, protowire.BytesType), []byte("selected"))
	// The native decoder canonicalizes the overlong tag for field 15.
	raw = append(raw, 0xf8, 0, 1, 0x70, 2, 0x78, 3)
	require.NoError(t, proto.Unmarshal(raw, &old))
	want, err := cutOf(&old)
	require.NoError(t, err)
	path := writePipelineRaftEnvelope(t, raw, crc32.Checksum(raw, crc32.MakeTable(crc32.Castagnoli)))
	require.NoError(t, os.Rename(path, filepath.Join(dir, want.name())))
	record := walSnapshotFor(old)
	native := raftpb.EnsureSnapshot(proto.CloneOf(&old))
	native.ProtoReflect().SetUnknown([]byte{0x70, 2, 0x78, 1, 0x78, 3})
	got, err := receivedDescriptorCut(root, &record, snapshotIdentity(native))
	require.NoError(t, err)
	require.Equal(t, want, got)
	native = raftpb.EnsureSnapshot(proto.CloneOf(&old))
	native.Data[len(native.Data)-1] ^= 1
	_, err = receivedDescriptorCut(root, &record, snapshotIdentity(native))
	require.ErrorIs(t, err, errReceivedNativeMismatch)
	native = raftpb.EnsureSnapshot(proto.CloneOf(&old))
	native.ProtoReflect().SetUnknown([]byte{0x78, 3, 0x70, 2, 0x78, 1})
	_, err = receivedDescriptorCut(root, &record, snapshotIdentity(native))
	require.ErrorIs(t, err, errReceivedNativeMismatch)
}

func TestReceivedNativePublicationIdentity(t *testing.T) {
	storage := newTrackedMemoryStorage()
	old := raftTestSnapshot(1, 1, []uint64{1}, []byte("old"))
	old.ProtoReflect().SetUnknown([]byte{0x78, 7})
	require.NoError(t, storage.ApplySnapshot(&old))
	require.NoError(t, storage.Append(nativeReceivedEntries(2, 2, 1)))
	payload := []byte("new")
	created, err := storage.CreateSnapshot(2, nil, payload)
	require.NoError(t, err)
	require.Equal(t, old.ProtoReflect().GetUnknown(), created.ProtoReflect().GetUnknown())
	payload[0]++
	created.Data[0]++
	created.ProtoReflect().SetUnknown(nil)
	_, cs, err := storage.InitialState()
	require.NoError(t, err)
	cs.Voters[0]++
	require.ErrorIs(t, storage.ApplySnapshot(&old), etcdraft.ErrSnapOutOfDate)
	current, err := storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, []byte("new"), current.Data)
	require.Equal(t, snapshotIdentity(current), storage.identity)

	untracked := &Engine{storage: etcdraft.NewMemoryStorage()}
	_, err = untracked.receivedPredecessorCut(&receivedWALInspection{})
	require.ErrorIs(t, err, errReceivedNativeMismatch)
}

func TestReceivedWALIdentityPageLoss(t *testing.T) {
	for _, mode := range []string{"identical", "slot", "page"} {
		t.Run(mode, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "table")
			require.NoError(t, err)
			defer f.Close()
			table, err := newReceivedIdentities(f, 100)
			require.NoError(t, err)
			a := sha256.Sum256([]byte("A"))
			_, _, err = table.first(7, 2, &a)
			require.NoError(t, err)
			if mode == "identical" {
				got, found, err := table.first(7, 2, &a)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, a, got)
				return
			}
			page := make([]byte, table.slots*receivedIdentitySize)
			_, err = f.ReadAt(page, 0)
			require.NoError(t, err)
			offset := bytes.Index(page, a[:]) - receivedKeyBytes
			require.GreaterOrEqual(t, offset, 0)
			if mode == "slot" {
				_, err = f.WriteAt(make([]byte, receivedIdentitySize), int64(offset))
			} else {
				start := int64(offset/receivedPageSize) * receivedPageSize
				_, err = f.WriteAt(make([]byte, receivedPageSize), start)
			}
			require.NoError(t, err)
			b := sha256.Sum256([]byte("B"))
			_, _, err = table.first(7, 2, &b)
			require.Error(t, err)
		})
	}
}

func TestReceivedWALRewriteCRCWidth(t *testing.T) {
	smallReceivedWAL(t)
	wal.SegmentSizeBytes = 4 << 20
	for _, overflow := range []int{0, 1} {
		f := newReceivedCutFixture(t)
		dir := filepath.Join(f.cfg.DataDir, walDirName)
		w, err := f.e.inspectReceivedCandidate(f.snapshot)
		require.NoError(t, err)
		table := crc32.MakeTable(crc32.Castagnoli)
		sibling := crc32.Update(0, table, w.header.metadata)
		for _, cut := range []*walpb.Snapshot{{Index: proto.Uint64(0), Term: proto.Uint64(0)}, w.cut} {
			raw, err := proto.Marshal(cut)
			require.NoError(t, err)
			sibling = crc32.Update(sibling, table, raw)
		}
		require.NoError(t, w.spool.close())
		path := lastWALFile(t, dir)
		info, err := os.Stat(path)
		require.NoError(t, err)
		source, err := scanReceivedSegment(path, info, 0, func(*walpb.Record) error { return nil })
		require.NoError(t, err)
		require.NotEqual(t, source, sibling)
		e := nativeReceivedEntries(2, 2, 1)[0]
		e.Data = make([]byte, receivedMaxFrame)
		envelope := &walpb.Record{Type: proto.Int64(wal.EntryType), Crc: proto.Uint32(^uint32(0))}
		raw, err := proto.Marshal(e)
		require.NoError(t, err)
		envelope.Data = raw
		e.Data = e.Data[:len(e.Data)-(proto.Size(envelope)-receivedMaxFrame)+overflow]
		for i := uint32(0); ; i++ {
			require.Less(t, i, uint32(4096))
			binary.LittleEndian.PutUint32(e.Data[len(e.Data)-4:], i)
			raw, err = proto.Marshal(e)
			require.NoError(t, err)
			if crc32.Update(source, table, raw) < 1<<28 && crc32.Update(sibling, table, raw) >= 1<<28 {
				break
			}
		}
		envelope.Data = raw
		require.Equal(t, receivedMaxFrame+overflow, proto.Size(envelope))
		require.NoError(t, f.e.persist.Save(nil, append([]*raftpb.Entry{e}, nativeReceivedEntries(3, 11, 1)...)))
		inspection, err := f.e.preflightReceivedStep(f.snapshot)
		if overflow != 0 {
			if inspection != nil {
				defer inspection.spool.close()
			}
			require.ErrorIs(t, err, errReceivedFrameBudget)
			require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			continue
		}
		require.NoError(t, err)
		f.e.receivedInspection = inspection
		t.Cleanup(f.e.finishReceivedInspection)
		r, image := f.stage(t)
		require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
		f.stop(t)
		for range 2 {
			engine, err := Open(t.Context(), f.cfg)
			require.NoError(t, err)
			require.NoError(t, engine.Close())
		}
	}
}

func TestReceivedWALLargeInlinePredecessor(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"inline", "token"} {
		t.Run(mode, func(t *testing.T) { checkReceivedPredecessorHeap(t, mode) })
	}
}

func checkReceivedPredecessorHeap(t *testing.T, mode string) {
	t.Helper()
	f := newReceivedCutFixture(t)
	var body []byte
	if mode == "inline" {
		body = make([]byte, 64<<20)
		binary.BigEndian.PutUint32(body[:4], 1)
		binary.BigEndian.PutUint32(body[4:8], uint32(len(body)-8))
		body[len(body)-1] = 7
		require.NoError(t, new(testStateMachine).Restore(bytes.NewReader(body)))
	} else {
		crc, err := writeFSMSnapshotFile(&testSnapshot{data: receivedValuePayload(t)}, f.e.fsmSnapDir, 2)
		require.NoError(t, err)
		body = encodeSnapshotToken(2, crc)
	}
	old := raftTestSnapshot(2, 1, []uint64{1, 2, 3}, body)
	old.ProtoReflect().SetUnknown([]byte{0x78, 7})
	want, err := cutOf(&old)
	require.NoError(t, err)
	require.NoError(t, f.e.persist.SaveSnap(&old))
	require.NoError(t, f.e.storage.ApplySnapshot(&old))
	require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)}, nativeReceivedEntries(3, 11, 1)))
	preflight := sampleReceivedHeap()
	defer preflight()
	receive, message, err := readLeasedChunk(t, f.e, receivedChunk(t, snapshotIndex(f.snapshot), f.snapshot.Data))
	require.NoError(t, err)
	require.True(t, receive.lease.matches(message.Snapshot))
	f.snapshot = message.Snapshot
	inspection, err := f.e.preflightReceivedStep(f.snapshot)
	require.NoError(t, err)
	f.e.receivedInspection = inspection
	defer f.e.finishReceivedInspection()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r, image := f.stage(t)
	runtime.ReadMemStats(&after)
	// Pending publication consumes the cut bound during preflight.
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(16<<20))
	require.Equal(t, want, r.Before)
	peak := preflight()
	runtime.KeepAlive(body)
	t.Logf("lease acquisition through preflight and pending publication peak HeapAlloc delta %d bytes", peak)
	if mode == "inline" {
		require.LessOrEqual(t, peak, uint64(64<<20))
	} else {
		require.Less(t, peak, uint64(len(old.Data)+(16<<20)))
	}
	replace := sampleReceivedHeap()
	defer replace()
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.e.finishReceivedLease(receive.lease, true)
	require.Less(t, replace(), uint64(64<<20))
	t.Logf("replacement peak HeapAlloc delta %d bytes", replace())
	f.stop(t)
	reopen := sampleReceivedHeap()
	defer reopen()
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	require.True(t, p.Pending())
	require.EqualValues(t, 10, p.SnapshotIndex())
	require.NoError(t, p.Close())
	t.Logf("pending reopen and displaced verification peak HeapAlloc delta %d bytes", reopen())
	require.Less(t, reopen(), uint64(64<<20))
	retire := sampleReceivedHeap()
	defer retire()
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	t.Logf("retirement peak HeapAlloc delta %d bytes", retire())
	require.Less(t, retire(), uint64(64<<20))
}
