package etcd

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestReceivedSnapshotOrdinarySelectionRejectsDifferentJournalCommit(t *testing.T) {
	dir := t.TempDir()
	selected := &ReceivedSnapshotOpen{selected: &walRestoreState{
		snapshot: raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(10), Term: proto.Uint64(2),
		}},
		hardState: raftpb.HardState{Commit: proto.Uint64(12)},
	}}
	journal := &mvccWALJournal{}
	journal.current.Binding.Generation[0] = 1
	journal.current.Boundary = mvccWALRecoveryBoundary{SnapshotIndex: 10, SnapshotTerm: 2, Commit: 11}
	cfg := OpenConfig{DataDir: dir, mvccWALJournal: journal}
	_, _, err := selected.recoverSelectedFSM(cfg, nil, filepath.Join(dir, fsmSnapDirName))
	require.ErrorContains(t, err, "did not select the authenticated snapshot boundary")
}

type standaloneJournalFSM struct {
	coldJournalHeaderFSM
	atMarker func()
}

func (f *standaloneJournalFSM) LastAppliedIndex() (uint64, bool, error) {
	if f.atMarker != nil {
		f.atMarker()
		f.atMarker = nil
	}
	return 11, true, nil
}

func TestStandaloneColdJournalPinnedHeader(t *testing.T) {
	for _, scenario := range []string{"selected", "receipt-mismatch", "swap-before", "swap-during", "swap-after-header"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			fsmDir, snapDir, walDir := filepath.Join(dir, fsmSnapDirName), filepath.Join(dir, snapDirName), filepath.Join(dir, walDirName)
			require.NoError(t, os.Mkdir(fsmDir, 0700))
			body := []byte("selected")
			crc := crc32.Checksum(body, crc32cTable)
			path := fsmSnapPath(fsmDir, 11)
			file := binary.BigEndian.AppendUint32(body, crc)
			require.NoError(t, os.WriteFile(path, file, 0600))
			state := bootstrapStateForPeers([]Peer{{NodeID: 1}}, encodeSnapshotToken(11, crc))
			state.Snapshot.Metadata.Index, state.HardState.Commit = proto.Uint64(11), proto.Uint64(11)
			logger := zap.NewNop()
			id := &WALIdentity{NodeID: 1}
			id.Identity.Cluster[0], id.BaselineDigest[0] = 1, 2
			disk, err := persistBootState(logger, walDir, snapDir, fsmDir, nil, state, id)
			require.NoError(t, err)
			require.NoError(t, disk.Persist.Close())
			boundary, _, err := readMVCCWALAt(t.Context(), dir, walDir)
			require.NoError(t, err)
			j := &mvccWALJournal{}
			j.current.Binding.Generation[0] = 1
			j.current.Boundary = boundary
			if scenario == "receipt-mismatch" {
				j.current.Boundary.BaseDigest[0] ^= 1
			}
			receipt := j.current
			swap := func() {
				require.NoError(t, os.Rename(path, path+".old"))
				require.NoError(t, os.WriteFile(path, file, 0600))
			}
			fsm := &standaloneJournalFSM{}
			if scenario == "swap-before" {
				fsm.atMarker = swap
			}
			called := false
			fsm.restore = func(r io.Reader) error {
				called = true
				if scenario == "swap-during" {
					swap()
				}
				if scenario == "swap-after-header" {
					fsm.atMarker = swap
				}
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, body, got)
				return nil
			}
			disk, err = loadWalStateWithRecoveryJournal(logger, walDir, snapDir, fsmDir, fsm, nil, nil, j, nil, id)
			if disk != nil {
				require.NoError(t, disk.Persist.Close())
			}
			require.Equal(t, receipt, j.current)
			checkColdJournalResult(t, scenario, disk, err, called)
		})
	}
}

type coldJournalHeaderFSM struct {
	StateMachine
	restore func(io.Reader) error
}

func (*coldJournalHeaderFSM) LastAppliedIndex() (uint64, bool, error)   { return 11, true, nil }
func (f *coldJournalHeaderFSM) RestoreSnapshotHeader(r io.Reader) error { return f.restore(r) }

func TestReceivedSnapshotColdJournalPinnedHeader(t *testing.T) {
	for _, scenario := range []string{"selected", "receipt-mismatch", "swap-before", "swap-during"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			fsmDir := filepath.Join(dir, fsmSnapDirName)
			require.NoError(t, os.Mkdir(fsmDir, 0700))
			body := []byte("selected")
			crc := crc32.Checksum(body, crc32cTable)
			path := fsmSnapPath(fsmDir, 10)
			require.NoError(t, os.WriteFile(path, binary.BigEndian.AppendUint32(body, crc), 0600))
			s := &walRestoreState{snapshot: raftpb.Snapshot{Data: encodeSnapshotToken(10, crc),
				Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(10), Term: proto.Uint64(2)}},
				hardState: raftpb.HardState{Commit: proto.Uint64(12)}}
			pinned, err := pinReceivedPayload(fsmDir, &s.snapshot)
			require.NoError(t, err)
			p := &ReceivedSnapshotOpen{selected: s, payload: pinned, walMetadata: []byte("wal metadata")}
			t.Cleanup(func() { require.NoError(t, p.Close()) })
			base, err := digestMVCCWALBase(t.Context(), dir, p.walMetadata, &s.snapshot)
			require.NoError(t, err)
			j := &mvccWALJournal{}
			j.current.Binding.Generation[0] = 1
			j.current.Boundary = mvccWALRecoveryBoundary{SnapshotIndex: 10, SnapshotTerm: 2, Commit: 12, BaseDigest: base}
			if scenario == "receipt-mismatch" {
				j.current.Boundary.BaseDigest[0] ^= 1
			}
			receipt := j.current
			swap := func() {
				require.NoError(t, os.Rename(path, path+".old"))
				require.NoError(t, os.WriteFile(path, binary.BigEndian.AppendUint32([]byte("replaced"), crc), 0600))
			}
			if scenario == "swap-before" {
				swap()
			}
			called := false
			cfg := OpenConfig{DataDir: dir, mvccWALJournal: j, StateMachine: &coldJournalHeaderFSM{restore: func(r io.Reader) error {
				called = true
				if scenario == "swap-during" {
					swap()
				}
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, body, got)
				return nil
			}}}
			index, external, err := p.recoverSelectedFSM(cfg, nil, fsmDir)
			require.False(t, external)
			require.Equal(t, receipt, j.current)
			require.Equal(t, scenario == "selected" || scenario == "swap-during", called)
			switch scenario {
			case "selected":
				require.NoError(t, err)
				require.Equal(t, uint64(11), index)
			case "receipt-mismatch":
				require.ErrorContains(t, err, "authenticated WAL base")
			default:
				require.ErrorContains(t, err, "received payload replaced")
			}
		})
	}
}

func checkColdJournalResult(t *testing.T, scenario string, disk *diskState, err error, called bool) {
	t.Helper()
	switch scenario {
	case "selected":
		require.NoError(t, err)
		require.Equal(t, uint64(11), disk.EffectiveApplied)
	case "receipt-mismatch":
		require.ErrorContains(t, err, "authenticated WAL base")
	default:
		require.ErrorContains(t, err, "received payload replaced")
	}
	require.Equal(t, scenario == "selected" || scenario == "swap-during" || scenario == "swap-after-header", called)
}
