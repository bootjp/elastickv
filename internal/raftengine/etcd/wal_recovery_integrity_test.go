package etcd

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Offsets are taken from the original, intact native WAL, before injecting a storage fault.
func writtenFrameOffsets(t *testing.T, data []byte) []int {
	t.Helper()
	var offsets []int
	for offset := 0; ; {
		word := binary.LittleEndian.Uint64(data[offset:])
		if word == 0 {
			return append(offsets, offset)
		}
		offsets = append(offsets, offset)
		size := int(word & maxWALFrameSize)
		offset += walFrameWord + (size+7)&^7
		require.LessOrEqual(t, offset+walFrameWord, len(data))
	}
}

func TestWALRecoveryCommittedTailIntegrity(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"intact", "state-type-bit", "state-type-bit-vote-two", "state-type-bit-vote-one", "expanded-lengths", "expanded-into-preallocation"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			require.NoError(t, f.e.persist.Save(f.state, nil))
			entry := nativeReceivedEntries(11, 11, 2)
			entry[0].Data = make([]byte, 1536) // Contains a full aligned zero sector.
			state := &raftpb.HardState{Term: entry[0].Term, Commit: entry[0].Index}
			votes := map[string]uint64{"state-type-bit-vote-two": 2, "state-type-bit-vote-one": 1}
			if vote, ok := votes[mode]; ok {
				state.Vote = proto.Uint64(vote)
			}
			require.NoError(t, f.e.persist.Save(state, entry))
			f.stop(t)
			path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			offsets := writtenFrameOffsets(t, data)
			start, hardState, end := offsets[len(offsets)-3], offsets[len(offsets)-2], offsets[len(offsets)-1]
			require.EqualValues(t, wal.StateType, data[hardState+9])
			switch mode {
			case "state-type-bit", "state-type-bit-vote-two", "state-type-bit-vote-one":
				data[hardState+9] ^= 1
			case "expanded-lengths", "expanded-into-preallocation":
				// Extend both size fields by the padded HardState frame, preserving
				// the original padding count and every byte after the prefix.
				growth := end - hardState
				if mode == "expanded-into-preallocation" {
					growth += 1024 // The final zero sector is beyond the intact HardState.
				}
				word := binary.LittleEndian.Uint64(data[start:])
				binary.LittleEndian.PutUint64(data[start:], word+uint64(growth))
				body := data[start+walFrameWord:]
				_, crcBytes := binary.Uvarint(body[3:])
				require.EqualValues(t, 0x1a, body[3+crcBytes])
				length := body[4+crcBytes:]
				size, n := binary.Uvarint(length)
				require.Equal(t, n, binary.PutUvarint(length, size+uint64(growth)))
			}
			require.NoError(t, os.WriteFile(path, data, 0600))
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "intact" {
					require.NoError(t, err)
					require.EqualValues(t, 11, p.CommitIndex())
					require.Len(t, p.selected.entries, 1)
					require.True(t, proto.Equal(entry[0], &p.selected.entries[0]))
				}
				if p != nil {
					require.NoError(t, p.Close())
				}
				if mode != "intact" {
					require.ErrorIs(t, err, ErrOfflineBaseline)
					require.Nil(t, p)
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.True(t, bytes.Equal(data, after))
				require.NoFileExists(t, path+".broken")
			}
		})
	}
}

func TestWALRecoveryTearAfterDataTag(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	entry, tear := alignWALTearAfterDataTag(t, f, path)
	require.NoError(t, f.e.persist.Save(nil, []*raftpb.Entry{entry}))
	f.stop(t)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	offsets := writtenFrameOffsets(t, data)
	start := offsets[len(offsets)-2] + walFrameWord
	// Parse the intact type and CRC fields to check the tear really leaves
	// the data tag on disk and removes its length and value.
	for range 2 {
		_, _, n := protowire.ConsumeField(data[start:])
		require.Positive(t, n)
		start += n
	}
	require.EqualValues(t, walRecordDataTag, data[start])
	require.Equal(t, start+1, tear)
	require.Zero(t, tear%walSectorSize)
	clear(data[tear:])
	require.NoError(t, os.WriteFile(path, data, 0600))
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.EqualValues(t, 10, p.CommitIndex())
		require.EqualValues(t, 10, p.SnapshotIndex())
		require.Empty(t, p.selected.entries)
		require.NoError(t, p.Close())
		backup, err := os.ReadFile(path + ".broken")
		require.NoError(t, err)
		require.Equal(t, data, backup)
	}
}

// Measure the actual end of the digest-bearing checkpoint and HardState.
// Repeating the same HardState advances the frame boundary without changing
// the committed cut or adding entries. Choose a tail CRC whose encoded width
// places the data tag in the last byte of the sector.
func alignWALTearAfterDataTag(t *testing.T, f *receivedCutFixture, path string) (*raftpb.Entry, int) {
	t.Helper()
	entry := nativeReceivedEntries(11, 11, 2)[0]
	entry.Data = make([]byte, 4)
	table := crc32.MakeTable(crc32.Castagnoli)
	for range walSectorSize / walFrameWord {
		require.NoError(t, f.e.persist.Save(f.state, nil))
		require.NoError(t, f.e.persist.Sync())
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		offsets := writtenFrameOffsets(t, data)
		last, end := offsets[len(offsets)-2], offsets[len(offsets)-1]
		size, _, ok := walFrameLength(data[last:])
		require.True(t, ok)
		state := &walpb.Record{}
		require.NoError(t, proto.Unmarshal(data[last+walFrameWord:last+walFrameWord+int(size)], state))
		tear := (end + walSectorSize) &^ (walSectorSize - 1)
		width := tear - (end + walFrameWord + walCRCValueOffset + protowire.SizeTag(3))
		if width < 1 || width > binary.MaxVarintLen32 {
			continue
		}
		for nonce := range uint32(4096) {
			binary.LittleEndian.PutUint32(entry.Data, nonce)
			raw, err := proto.Marshal(entry)
			require.NoError(t, err)
			crc := crc32.Update(state.GetCrc(), table, raw)
			if protowire.SizeVarint(uint64(crc)) == width {
				return entry, tear
			}
		}
	}
	t.Fatal("could not align WAL data tag with a sector boundary")
	return nil, 0
}

func TestRollbackStageMissingMiddleSegment(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"owned", "unmarked", "owned-with-unknown-file", "owned-with-repair-backup", "duplicate-sequence", "foreign-temp"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			entries := nativeReceivedEntries(2, 5, 1)
			for _, e := range entries {
				e.Data = make([]byte, 48<<10)
				require.NoError(t, f.e.persist.Save(nil, []*raftpb.Entry{e}))
			}
			r, _ := f.stage(t)
			require.False(t, r.Replace)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			dir := f.cfg.DataDir
			image, err := readRuntimeNamespaceWAL(filepath.Join(dir, walDirName))
			require.NoError(t, err)
			stage := r.rollbackStage(dir)
			require.NoError(t, r.copyPredecessor(stage, image))
			names := listWALFiles(t, stage)
			require.Len(t, names, 3)
			require.NoError(t, os.Remove(filepath.Join(stage, names[1])))
			addRollbackStageFixtureFiles(t, mode, stage, names[2])
			before, err := baselineTreeDigest(t.Context(), stage, "")
			require.NoError(t, err)
			if mode != "unmarked" {
				require.NoError(t, os.Link(filepath.Join(dir, receivedPendingName), stage+".building"))
			}
			if mode == "foreign-temp" {
				_, err := claimRollbackBuild(dir, stage, stage+".building", false)
				require.Error(t, err)
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "owned" {
					require.NoError(t, err)
					require.Equal(t, r.Before.Index, p.SnapshotIndex())
					require.Equal(t, r.BeforeCommit, p.CommitIndex())
					require.Len(t, p.selected.entries, len(entries))
					for i, entry := range entries {
						require.True(t, proto.Equal(entry, &p.selected.entries[i]))
					}
					require.NoError(t, p.Close())
					require.NoFileExists(t, stage+".building")
					continue
				}
				require.Error(t, err)
				require.Nil(t, p)
				after, err := baselineTreeDigest(t.Context(), stage, "")
				require.NoError(t, err)
				require.Equal(t, before, after)
				if mode == "foreign-temp" {
					content, err := os.ReadFile(stage + ".tmp")
					require.NoError(t, err)
					require.Equal(t, "keep", string(content))
				}
			}
		})
	}
}

func addRollbackStageFixtureFiles(t *testing.T, mode, stage, lastSegment string) {
	t.Helper()
	if mode == "owned-with-unknown-file" {
		require.NoError(t, os.WriteFile(filepath.Join(stage, "unknown"), []byte("keep"), 0600))
	}
	switch mode {
	case "owned-with-repair-backup":
		require.NoError(t, os.WriteFile(filepath.Join(stage, "0000000000000000-0000000000000000.wal.broken"), []byte("keep"), 0600))
	case "duplicate-sequence":
		// A forward gap precedes the duplicate in directory order.
		duplicate := strings.SplitN(lastSegment, "-", 2)[0] + "-ffffffffffffffff.wal"
		require.NoError(t, os.WriteFile(filepath.Join(stage, duplicate), []byte("keep"), 0600))
		_, err := inspectNamespaceWAL(stage)
		require.ErrorIs(t, err, ErrOfflineBaseline)
		require.NotErrorIs(t, err, errRuntimeWALSegmentGap)
	case "foreign-temp":
		require.NoError(t, os.WriteFile(stage+".tmp", []byte("keep"), 0600))
	}
}

func TestWALRecoveryPhysicalEntryIdentity(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"identical", "different-kind", "different-data", "different-extension"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.state.Vote = proto.Uint64(2)
			require.NoError(t, f.e.persist.Save(f.state, nil))
			original := nativeReceivedEntries(11, 11, 2)[0]
			original.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
			require.NoError(t, f.e.persist.Save(nil, []*raftpb.Entry{original}))
			rewrite := proto.CloneOf(original)
			switch mode {
			case "different-kind":
				rewrite.Type = raftpb.EntryConfChangeV2.Enum()
			case "different-data":
				rewrite.Data = []byte("other")
			case "different-extension":
				rewrite.ProtoReflect().SetUnknown([]byte{0x78, 0x02})
			}
			state := &raftpb.HardState{Term: original.Term, Vote: proto.Uint64(2), Commit: original.Index}
			require.NoError(t, f.e.persist.Save(state, []*raftpb.Entry{rewrite}))
			f.stop(t)
			path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "identical" {
					require.NoError(t, err)
					require.EqualValues(t, 11, p.CommitIndex())
					require.Len(t, p.selected.entries, 1)
					require.True(t, proto.Equal(original, &p.selected.entries[0]))
					require.NoError(t, p.Close())
				} else {
					if p != nil {
						require.NoError(t, p.Close())
					}
					require.ErrorIs(t, err, ErrOfflineBaseline)
					require.Nil(t, p)
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, before, after)
				require.NoFileExists(t, path+".broken")
			}
		})
	}
}

func TestWALRecoveryUnknownOuterExtent(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(11, 11, 2)))
	f.stop(t)
	path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	offsets := writtenFrameOffsets(t, data)
	start := offsets[len(offsets)-2]
	length, _, ok := walFrameLength(data[start:])
	require.True(t, ok)
	body := data[start+walFrameWord:]
	var record walpb.Record
	require.NoError(t, proto.Unmarshal(body[:length], &record))
	// An inert extension of the final record isolates envelope validation
	// from both the data CRC and the semantics of any following record.
	unknown := protowire.AppendBytes(protowire.AppendTag(nil, 4, protowire.BytesType), []byte("extension"))
	record.ProtoReflect().SetUnknown(unknown)
	encoded, err := proto.Marshal(&record)
	require.NoError(t, err)
	size := uint64(len(encoded))
	if pad := -size & 7; pad != 0 {
		size |= (0x80 | pad) << 56
	}
	binary.LittleEndian.PutUint64(data[start:], size)
	copy(body, encoded)
	require.NoError(t, os.WriteFile(path, data, 0600))
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		if p != nil {
			require.NoError(t, p.Close())
		}
		require.ErrorIs(t, err, ErrOfflineBaseline)
		require.Nil(t, p)
		after, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, data, after)
		require.NoFileExists(t, path+".broken")
	}
}

func TestWALRecoveryTornEntryWithSegmentHeaderInPayload(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"segment-header", "empty-hard-state"} {
		t.Run(mode, func(t *testing.T) { tornEntryWithEmbeddedFrame(t, mode) })
	}
}

func tornEntryWithEmbeddedFrame(t *testing.T, mode string) {
	t.Helper()
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	header := data[:writtenFrameOffsets(t, data)[1]]
	entry := nativeReceivedEntries(11, 11, 2)
	if mode == "empty-hard-state" {
		record := &walpb.Record{Type: proto.Int64(wal.StateType), Crc: proto.Uint32(0), Data: []byte{}}
		body, err := proto.Marshal(record)
		require.NoError(t, err)
		pad := -len(body) & 7
		header = binary.LittleEndian.AppendUint64(nil, uint64(len(body))|uint64(0x80|pad)<<56)
		header = append(header, body...)
		header = append(header, make([]byte, pad)...)
	}
	entry[0].Data = bytes.Repeat([]byte{0x55}, 2048)
	// Place the native header in all eight alignments without depending on
	// the length of the CRC varint written by the encoder.
	for i := range walFrameWord {
		copy(entry[0].Data[64+i*(len(header)+1):], header)
	}
	require.NoError(t, f.e.persist.Save(nil, entry))
	f.stop(t)
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	offsets := writtenFrameOffsets(t, data)
	start := offsets[len(offsets)-2]
	length, _, ok := walFrameLength(data[start:])
	require.True(t, ok)
	lastSector := (start + walFrameWord + int(length) - 1) &^ (walSectorSize - 1)
	clear(data[lastSector:])
	require.NoError(t, os.WriteFile(path, data, 0600))
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.EqualValues(t, 10, p.CommitIndex())
		require.EqualValues(t, 10, p.SnapshotIndex())
		require.Empty(t, p.selected.entries)
		require.NoError(t, p.Close())
		backup, err := os.ReadFile(path + ".broken")
		require.NoError(t, err)
		require.Equal(t, data, backup)
	}
}

func TestRollbackInterruptedCreate(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"owned-empty", "unmarked-empty", "owned-foreign-file", "owned-directory-with-file"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			stage := r.rollbackStage(f.cfg.DataDir)
			if mode != "unmarked-empty" {
				require.NoError(t, os.Link(filepath.Join(f.cfg.DataDir, receivedPendingName), stage+".building"))
			}
			temp := stage + ".tmp"
			if mode != "owned-foreign-file" {
				require.NoError(t, os.Mkdir(temp, 0700))
			}
			foreign := temp
			if mode == "owned-directory-with-file" {
				foreign = filepath.Join(temp, "foreign")
			}
			if mode == "owned-directory-with-file" || mode == "owned-foreign-file" {
				require.NoError(t, os.WriteFile(foreign, []byte("keep"), 0600))
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "owned-empty" {
					require.NoError(t, err)
					require.Equal(t, r.Before.Index, p.SnapshotIndex())
					require.Equal(t, r.BeforeCommit, p.CommitIndex())
					require.NoError(t, p.Close())
					continue
				}
				require.Error(t, err)
				require.Nil(t, p)
				if mode == "unmarked-empty" {
					require.DirExists(t, temp)
					continue
				}
				b, err := os.ReadFile(foreign)
				require.NoError(t, err)
				require.Equal(t, "keep", string(b))
			}
		})
	}
}

func TestWALRecoveryEffectiveSuffix(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"committed-truncation", "committed-term-change", "uncommitted-term-regression", "uncommitted-overwrite", "entry-to-state", "legacy-leave-joint", "shadow-above-cut"} {
		t.Run(mode, func(t *testing.T) {
			cfg, path, data, entries := effectiveSuffixFixture(t, mode)
			accept := mode == "uncommitted-overwrite" || mode == "legacy-leave-joint"
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(cfg)
				if accept {
					require.NoError(t, err)
					require.EqualValues(t, 10, p.CommitIndex())
					require.Len(t, p.selected.entries, 1)
					require.True(t, proto.Equal(entries[0], &p.selected.entries[0]))
				}
				if p != nil {
					require.NoError(t, p.Close())
				}
				if !accept {
					require.ErrorIs(t, err, ErrOfflineBaseline)
					require.Nil(t, p)
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, data, after)
				require.NoFileExists(t, path+".broken")
			}
		})
	}
}

func effectiveSuffixFixture(t *testing.T, mode string) (OpenConfig, string, []byte, []*raftpb.Entry) {
	t.Helper()
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	f.state.Vote = proto.Uint64(2)
	require.NoError(t, f.e.persist.Save(f.state, nil))
	entries := nativeReceivedEntries(11, 12, 2)
	switch mode {
	case "entry-to-state", "legacy-leave-joint":
		entry := entries[0]
		entry.Type = raftpb.EntryConfChangeV2.Enum()
		entry.Data = nil
		if mode == "entry-to-state" {
			change := &raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{NodeId: proto.Uint64(4)}}}
			var err error
			entry.Data, err = proto.Marshal(change)
			require.NoError(t, err)
		}
		require.NoError(t, f.e.persist.Save(nil, []*raftpb.Entry{entry, entry}))
		entries = entries[:1]
	case "committed-truncation", "committed-term-change":
		f.state.Commit = entries[1].Index
		require.NoError(t, f.e.persist.Save(f.state, entries))
		rewrite := entries[:1]
		if mode == "committed-term-change" {
			rewrite = nativeReceivedEntries(11, 12, 3)
		}
		require.NoError(t, f.e.persist.Save(nil, rewrite))
	case "shadow-above-cut":
		require.NoError(t, f.e.persist.Save(nil, entries))
		require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(7, 9, 2)))
	case "uncommitted-term-regression":
		entries[0].Term = proto.Uint64(3)
		require.NoError(t, f.e.persist.Save(nil, entries))
	case "uncommitted-overwrite":
		require.NoError(t, f.e.persist.Save(nil, entries))
		entries = nativeReceivedEntries(11, 11, 3)
		f.state.Term = proto.Uint64(3)
		require.NoError(t, f.e.persist.Save(f.state, entries))
	}
	f.stop(t)
	path := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	if mode == "entry-to-state" {
		offsets := writtenFrameOffsets(t, data)
		tag := offsets[len(offsets)-2] + 9
		require.EqualValues(t, wal.EntryType, data[tag])
		data[tag] = byte(wal.StateType)
		require.NoError(t, os.WriteFile(path, data, 0600))
	}
	return f.cfg, path, data, entries
}

func TestWALRecoveryPendingRejectsInvalidPrefixBeforeRepair(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, _ := f.stage(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(11, 11, 1)))
	require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(12, 12, 2)))
	f.stop(t)
	segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	truncateInsideLastRecord(t, segment)
	torn, err := os.ReadFile(segment)
	require.NoError(t, err)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.ErrorIs(t, err, ErrOfflineBaseline)
		require.Nil(t, p)
		after, err := os.ReadFile(segment)
		require.NoError(t, err)
		require.Equal(t, torn, after)
		require.NoFileExists(t, segment+".broken")
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		require.FileExists(t, filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor))
	}
}
