package etcd

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestReceivedWALMultisegmentDifferential(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"equal-entry", "overwrite", "equal-snapshot", "physical-snapshot-order"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			const candidate = 10
			entries := nativeReceivedEntries(2, candidate, 1)
			entries[0].Data = bytes.Repeat([]byte("w"), 40<<10)
			entries[1].Type = raftpb.EntryConfChange.Enum()
			entries[2].Type = raftpb.EntryConfChangeV2.Enum()
			entries[2].ProtoReflect().SetUnknown([]byte{0x78, 0x01})
			require.NoError(t, f.e.persist.Save(nil, entries))
			finalCommit := uint64(5)
			if mode == "overwrite" {
				require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(11, 12, 1)))
				require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(7, 9, 2)))
				require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(8, 9, 3)))
			}
			if mode == "equal-snapshot" || mode == "physical-snapshot-order" {
				require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
				finalCommit = candidate
			}
			if mode == "physical-snapshot-order" {
				later := raftTestSnapshot(7, 1, []uint64{2, 3}, []byte("exact older cut"))
				require.NoError(t, f.e.persist.SaveSnap(&later))
			}
			require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(finalCommit)}, nil))
			f.stop(t)
			dir := filepath.Join(f.cfg.DataDir, walDirName)
			for range 2 {
				want, err := readRuntimeNamespaceWAL(dir)
				// Native segment selection requires the snapshot to be present
				// in the selected segment or a later one.
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(want.segmentPaths), 2)
				got, err := inspectReceivedWAL(f.cfg.DataDir, dir, candidate, true)
				require.NoError(t, err)
				require.Equal(t, want.entrySequence.Sum(nil), got.header.entrySequence.Sum(nil))
				require.Equal(t, want.metadata, got.header.metadata)
				require.True(t, proto.Equal(want.hardState, got.header.hardState))
				require.Equal(t, mode != "equal-entry", got.replace)
				prior, err := selectedReceivedDescriptor(f.cfg.DataDir, want)
				require.NoError(t, err)
				selected, err := descriptorForRecord(filepath.Join(f.cfg.DataDir, snapDirName), got.cut)
				require.NoError(t, err)
				require.True(t, proto.Equal(prior, selected))
				last := snapshotIndex(prior)
				require.NoError(t, got.spool.stream(func(batch []*raftpb.Entry) error {
					for _, e := range batch {
						last++
						require.True(t, proto.Equal(want.entries[last], e))
					}
					return nil
				}))
				require.Equal(t, min(uint64(candidate), want.lastIndex()), last)
				require.NoError(t, got.spool.close())
			}
		})
	}
}

func TestReceivedWALReplayDifferential(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"committed-truncation", "committed-term-change", "uncommitted-term-regression", "uncommitted-overwrite", "entry-to-state", "legacy-leave-joint", "shadow-above-cut"} {
		t.Run(mode, func(t *testing.T) {
			cfg, path, data, _ := effectiveSuffixFixture(t, mode)
			dir := filepath.Join(cfg.DataDir, walDirName)
			_, oracle := readRuntimeNamespaceWAL(dir)
			for range 2 {
				got, err := inspectReceivedWAL(cfg.DataDir, dir, 15, true)
				if oracle == nil {
					require.NoError(t, err)
					require.NoError(t, got.spool.close())
				} else {
					require.Error(t, err)
					require.Nil(t, got)
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, data, after)
			}
		})
	}
}

func TestReceivedWALPhysicalRefusals(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"gap-committed", "gap-uncommitted", "physical-conflict", "crc", "tail", "extent", "oversized", "alias", "replaced"} {
		t.Run(mode, func(t *testing.T) {
			root, dir := receivedRefusalFixture(t, mode)
			path := lastWALFile(t, dir)
			inv, err := inspectNamespaceWAL(dir)
			require.NoError(t, err)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			if tamperReceivedFile(t, root, dir, path, mode, data, inv) {
				return
			}
			require.NoError(t, os.WriteFile(path, data, 0600))
			for range 2 {
				_, err = inspectReceivedWAL(root, dir, 4, true)
				require.Error(t, err)
				if mode == "oversized" {
					require.ErrorIs(t, err, errReceivedFrameBudget)
				}
				if mode == "physical-conflict" {
					require.ErrorContains(t, err, "same index and term")
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, data, after)
				require.NoFileExists(t, path+".broken")
			}
		})
	}
}

func receivedRefusalFixture(t *testing.T, mode string) (string, string) {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, walDirName)
	w, err := wal.Create(zap.NewNop(), dir, []byte("legacy"))
	require.NoError(t, err)
	es := nativeReceivedEntries(1, 3, 1)
	commit := uint64(1)
	if mode == "gap-committed" || mode == "gap-uncommitted" {
		es = []*raftpb.Entry{es[0], es[2]}
		if mode == "gap-committed" {
			commit = 3
		}
	}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(commit)}, es))
	if mode == "physical-conflict" {
		require.NoError(t, w.Save(nil, nativeReceivedEntries(2, 2, 2)))
		es[2].ProtoReflect().SetUnknown([]byte{0x78, 0x03})
		require.NoError(t, w.Save(nil, nativeReceivedEntries(2, 2, 1)))
		require.NoError(t, w.Save(nil, es[2:]))
	}
	require.NoError(t, w.Close())
	return root, dir
}
func tamperReceivedFile(t *testing.T, root, dir, path, mode string, data []byte, inv namespaceWALInventory) bool {
	t.Helper()
	offsets := writtenFrameOffsets(t, data)
	start := offsets[len(offsets)-2]
	switch mode {
	case "crc":
		data[start+11] ^= 1
	case "tail":
		data[len(data)-1] = 1
	case "extent":
		binary.LittleEndian.PutUint64(data[start:], 24)
	case "oversized":
		binary.LittleEndian.PutUint64(data[start:], receivedMaxFrame+8)
	case "alias":
		require.NoError(t, os.Link(path, filepath.Join(root, "alias")))
	case "replaced":
		require.NoError(t, os.Rename(path, filepath.Join(root, "old")))
		require.NoError(t, os.WriteFile(path, data, 0600))
		require.Error(t, checkReceivedInventory(dir, inv))
		return true
	}
	return false
}

func TestReceivedWALSpoolCorruption(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"payload", "index", "journal"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 11, 1)))
			r, image := f.stage(t)
			s := image.spool
			row, err := readReceivedRow(s.stack, s.prefixStart, nil)
			require.NoError(t, err)
			switch mode {
			case "payload":
				_, err = s.data.WriteAt([]byte{0xff}, row.Offset)
			case "index":
				row.Commit++
				err = row.put(s.stack, s.prefixStart, nil)
			case "journal":
				row.Commit++
				err = row.put(s.journal, s.rows-1, nil)
				require.NoError(t, err)
				require.Error(t, image.validate(f.cfg.DataDir, []string{"0000000000000000-0000000000000000.wal"}))
				return
			}
			require.NoError(t, err)
			require.Error(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			f.stop(t)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.NoError(t, err)
				require.EqualValues(t, 1, p.SnapshotIndex())
				require.NoError(t, p.Close())
			}
		})
	}
}

func TestReceivedWALOversizedPreflight(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	es := nativeReceivedEntries(2, 2, 1)
	es[0].Data = make([]byte, receivedMaxFrame)
	require.NoError(t, f.e.persist.Save(nil, es))
	p, err := pinReceivedPayload(f.e.fsmSnapDir, f.snapshot)
	require.NoError(t, err)
	defer p.close()
	_, _, err = f.e.prepareReceivedRecord(f.snapshot, f.state, p, nil)
	require.ErrorIs(t, err, errReceivedFrameBudget)
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	f.stop(t)
	for range 2 {
		old, err := readRuntimeNamespaceWAL(filepath.Join(f.cfg.DataDir, walDirName))
		require.NoError(t, err)
		require.True(t, proto.Equal(es[0], old.entries[2]))
	}
}

func TestReceivedWALSelectedDescriptorBeforeSeed(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.Save(nil, nativeReceivedEntries(2, 12, 1)))
	r, image := f.stage(t)
	path := filepath.Join(f.cfg.DataDir, snapDirName, r.Before.name())
	s, err := descriptorForRecord(filepath.Dir(path), image.cut)
	require.NoError(t, err)
	s.Data = []byte("different descriptor with same metadata")
	// Inject a descriptor replacement independently of the checkpoint writer.
	require.NoError(t, snap.New(zap.NewNop(), filepath.Dir(path)).SaveSnap(s))
	_, err = r.seedSibling(f.cfg.DataDir, image)
	require.ErrorContains(t, err, "descriptor changed")
	require.NoDirExists(t, filepath.Join(f.cfg.DataDir, r.Sibling))
}

func TestReceivedWALCandidateFrameBudget(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	// A packed voters field this large cannot fit even before its envelope.
	f.snapshot.Metadata.ConfState.Voters = make([]uint64, receivedMaxFrame)
	_, _, err := f.e.prepareReceivedRecord(f.snapshot, f.state, nil, nil)
	require.ErrorIs(t, err, errReceivedFrameBudget)
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}

func TestReceivedWALMissingSelectedDescriptor(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	require.NoError(t, os.Remove(filepath.Join(f.cfg.DataDir, snapDirName, formatSnapName(2, 10))))
	for range 2 {
		_, _, err := f.e.prepareReceivedRecord(f.snapshot, f.state, nil, nil)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	}
}

func TestReceivedWALOversizedIngress(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"protected", "unary"} {
		t.Run(mode, func(t *testing.T) {
			e, _, client := leaseQueueFixture(t)
			fsm := &testStateMachine{}
			cfg := OpenConfig{DataDir: e.dataDir, NodeID: e.nodeID, LocalID: e.localID, LocalAddress: e.localAddress, Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}, Bootstrap: true, StateMachine: fsm}
			boot, err := prepareOpenState(cfg)
			require.NoError(t, err)
			e.persist, e.storage = boot.disk.Persist, boot.disk.Storage
			e.recoveredIdentity = boot.disk.VerifiedIdentity
			e.fsm = fsm
			e.raftCutoverIndex = orInertCutover(nil)
			e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
			e.transport.SetFSMSnapDir(e.fsmSnapDir)
			es := nativeReceivedEntries(2, 2, 1)
			es[0].Data = encodeProposalEnvelope(1, make([]byte, receivedMaxFrame))
			require.NoError(t, e.persist.Save(nil, es))
			require.NoError(t, e.storage.Append(es))
			e.rawNode = mustRawNode(t, e.storage, 1)
			t.Cleanup(func() {
				if !e.closed && e.persist != nil {
					require.NoError(t, e.persist.Close())
				}
			})
			before := e.rawNode.BasicStatus()
			if mode == "protected" {
				stream := sendReceivedChunk(t, t.Context(), client, receivedChunk(t, 10, receivedValuePayload(t)))
				_, err = stream.CloseAndRecv()
				require.NoError(t, err)
				require.False(t, e.handleProtectedStep(<-e.protectedPriorityStepCh))
			} else {
				s := raftTestSnapshot(10, 2, []uint64{1, 2, 3}, receivedValuePayload(t))
				e.handleStep(raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Snapshot: &s})
			}
			require.NoError(t, e.Err())
			require.Equal(t, before.GetTerm(), e.rawNode.BasicStatus().GetTerm())
			require.Empty(t, e.peerDispatchers[2].normal)
			require.Empty(t, e.receivedLeases)
			require.Zero(t, receivePinCount(e, 10))
			require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
			value := []byte("applied after snapshot refusal")
			next := nativeReceivedEntries(2, 2, 2)
			next[0].Data = encodeProposalEnvelope(2, value)
			e.handleStep(raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Index: proto.Uint64(1), LogTerm: proto.Uint64(1), Commit: proto.Uint64(2), Entries: next})
			require.NoError(t, e.drainReady())
			require.EqualValues(t, 2, e.applied)
			require.Equal(t, [][]byte{value}, fsm.Applied())
		})
	}
}

func TestReceivedWALPendingCoveredPayload(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	es := nativeReceivedEntries(2, 9, 1)
	for _, e := range es {
		e.Data = bytes.Repeat([]byte("w"), 32<<10)
	}
	require.NoError(t, f.e.persist.Save(nil, es))
	r, w := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, w, f.snapshot, f.state))
	f.stop(t)
	for range 2 {
		p := &ReceivedSnapshotOpen{cfg: f.cfg}
		i, err := p.readPendingWAL(filepath.Join(f.cfg.DataDir, walDirName), r)
		require.NoError(t, err)
		for _, entry := range i.entries {
			require.Zero(t, len(entry.Data), "covered entry %d", entry.GetIndex())
		}
		p, err = PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.True(t, p.Pending())
		require.True(t, proto.Equal(&p.selected.hardState, f.state))
		require.Empty(t, p.selected.entries)
		require.NoError(t, p.Close())
	}
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}
