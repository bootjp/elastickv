package etcd

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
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

func TestReceivedSnapshotColdPinnedHeaderRejectsMalformedBackupJournal(t *testing.T) {
	for _, name := range []string{"plaintext", "encrypted"} {
		t.Run(name, func(t *testing.T) {
			checkColdPinnedBackupJournal(t, name == "encrypted")
		})
	}
}

func checkColdPinnedBackupJournal(t *testing.T, encrypted bool) {
	t.Helper()
	const snapshotIndex, commit, term = 10, 11, 2
	dir := t.TempDir()
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, os.Mkdir(fsmDir, 0700))
	snap, err := kv.NewKvFSMWithHLC(store.NewMVCCStore(), kv.NewHLC()).Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	crc := crc32.Checksum(image.Bytes(), crc32cTable)
	require.NoError(t, os.WriteFile(fsmSnapPath(fsmDir, snapshotIndex), binary.BigEndian.AppendUint32(image.Bytes(), crc), 0600))
	snapshot := raftpb.Snapshot{Data: encodeSnapshotToken(snapshotIndex, crc),
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(snapshotIndex), Term: proto.Uint64(term)}}
	metadata := []byte("wal metadata")
	base, err := digestMVCCWALBase(t.Context(), dir, metadata, &snapshot)
	require.NoError(t, err)
	journal := &mvccWALJournal{}
	journal.current.Binding.Generation[0] = 1
	journal.current.Boundary = mvccWALRecoveryBoundary{SnapshotIndex: snapshotIndex, SnapshotTerm: term, Commit: commit, BaseDigest: base}
	path := filepath.Join(dir, "fsm.db")
	opts := coldBackupJournalStoreOptions(t, encrypted)
	st, err := store.NewPebbleStore(path, opts...)
	require.NoError(t, err)
	control := testutil.RequireType[store.ReplicatedControlStore](t, st)
	applied, err := control.ApplyReplicatedControlState(t.Context(), []byte(store.ReplicatedControlPrefix+"backup-pins"), []byte("{"), commit)
	require.NoError(t, err)
	require.True(t, applied)
	require.NoError(t, st.Close())
	for range 2 {
		checkColdPinnedBackupJournalRestart(t, dir, fsmDir, path, opts, &snapshot, metadata, journal)
	}
}

func coldBackupJournalStoreOptions(t *testing.T, encrypted bool) []store.PebbleStoreOption {
	t.Helper()
	if !encrypted {
		return nil
	}
	keys := encryption.NewKeystore()
	require.NoError(t, keys.Set(1, bytes.Repeat([]byte{7}, encryption.KeySize)))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	return []store.PebbleStoreOption{store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 0), func() (uint32, bool) { return 1, true })}
}

func checkColdPinnedBackupJournalRestart(t *testing.T, dir, fsmDir, path string, opts []store.PebbleStoreOption,
	snapshot *raftpb.Snapshot, metadata []byte, journal *mvccWALJournal,
) {
	t.Helper()
	st, err := store.NewPebbleStore(path, opts...)
	require.NoError(t, err)
	defer st.Close()
	state := kv.NewKvFSMWithHLC(st, kv.NewHLC())
	fsm := coldJournalHeaderOnlyFSM{coldJournalRecoveryFSM: testutil.RequireType[coldJournalRecoveryFSM](t, state)}
	s := &walRestoreState{snapshot: *snapshot, hardState: raftpb.HardState{Commit: proto.Uint64(journal.current.Boundary.Commit)}}
	payload, err := pinReceivedPayload(fsmDir, snapshot)
	require.NoError(t, err)
	p := &ReceivedSnapshotOpen{selected: s, payload: payload, walMetadata: metadata}
	defer p.Close()
	receipt := journal.current
	index, external, err := p.recoverSelectedFSM(OpenConfig{DataDir: dir, StateMachine: fsm, mvccWALJournal: journal}, nil, fsmDir)
	require.ErrorContains(t, err, "restore verified snapshot header: recover replicated backup pins: decode replicated backup pins")
	require.Zero(t, index)
	require.False(t, external)
	require.Equal(t, receipt, journal.current)
}

type coldJournalRecoveryFSM interface {
	StateMachine
	raftengine.AppliedIndexReader
	RestoreSnapshotHeader(io.Reader) error
}

type coldJournalHeaderOnlyFSM struct{ coldJournalRecoveryFSM }

func (coldJournalHeaderOnlyFSM) Apply([]byte) any { panic("cold pinned recovery must skip apply") }

func (coldJournalHeaderOnlyFSM) Restore(io.Reader) error {
	panic("cold pinned recovery must skip body restore")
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
