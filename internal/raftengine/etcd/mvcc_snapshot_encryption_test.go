package etcd

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const snapshotEncryptionCrashDirEnv = "ELASTICKV_TEST_SNAPSHOT_ENCRYPTION_CRASH_DIR"

type encryptionPublicationCrashFSM struct {
	StateMachine
	raftengine.SnapshotGenerationRestorer
	raftengine.PendingSnapshotTailRestorer
	afterWAL bool
}

func (f encryptionPublicationCrashFSM) RestorePendingRaftSnapshotGenerationTail(
	r io.Reader, index, commit uint64, stamp []byte, apply func(StateMachine) error, complete func() error,
) (raftengine.ReceivedSnapshotOwner, error) {
	return f.PendingSnapshotTailRestorer.RestorePendingRaftSnapshotGenerationTail(r, index, commit, stamp, apply, func() error {
		if f.afterWAL {
			if err := complete(); err != nil {
				return err
			}
		}
		stopSnapshotCrashProcess()
		return nil
	})
}

func TestSelectedSnapshotEncryptionCrashRecovery(t *testing.T) {
	t.Run("before WAL publication", func(t *testing.T) { checkSelectedSnapshotEncryptionCrash(t, false) })
	t.Run("after WAL publication", func(t *testing.T) { checkSelectedSnapshotEncryptionCrash(t, true) })
}

func checkSelectedSnapshotEncryptionCrash(t *testing.T, afterWAL bool) {
	t.Helper()
	dir := t.TempDir()
	provisionDir := t.TempDir()
	sidecarPath := filepath.Join(dir, encryption.SidecarFilename)
	kekPath := filepath.Join(dir, "kek")
	require.NoError(t, os.WriteFile(kekPath, make([]byte, encryption.KeySize), 0600))
	wrapper, err := kek.NewFileWrapper(kekPath)
	require.NoError(t, err)

	seedMVCCReceivedCrashFixture(t, dir)
	var fixture mvccStartupFixture
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccSnapshotCrashFixtureFile, &fixture))
	receipt := fixture.Receipt
	provision := mvccRecoveryProvision{Key: testMVCCReceiptKey, Receipt: receipt}
	copy(provision.Introduced[:], provision.introductionTag())
	require.NoError(t, writeMVCCWALJournalRecord(provisionDir, filepath.Base(mvccProvisionFile(provisionDir, receipt.Binding.Group)), provision))

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSelectedSnapshotEncryptionCrashChild$")
	cmd.Env = append(os.Environ(), snapshotEncryptionCrashDirEnv+"="+dir,
		"ELASTICKV_TEST_SNAPSHOT_ENCRYPTION_CRASH_AFTER_WAL="+strconv.FormatBool(afterWAL))
	out, err := cmd.CombinedOutput()
	var killed *exec.ExitError
	require.ErrorAs(t, err, &killed, "%s", out)
	state, ok := killed.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, state.Signal(), "%s", out)
	require.NoFileExists(t, sidecarPath)

	recoverEncryption := func() error {
		return RecoverSelectedSnapshotEncryption(t.Context(), dir, provisionDir, receipt.Binding.Group, receipt.Binding.Replica, sidecarPath, wrapper)
	}
	requireSnapshotEncryptionTamperRefused(t, dir, sidecarPath, recoverEncryption)
	require.NoError(t, recoverEncryption())
	sc, err := encryption.ReadSidecar(sidecarPath)
	require.NoError(t, err)
	require.Equal(t, uint64(snapshotCrashIndex+3), sc.RaftAppliedIndex)
	require.Equal(t, uint64(snapshotCrashIndex+2), sc.RaftEnvelopeCutoverIndex)
	require.Equal(t, uint32(3), sc.Active.Raft)
	require.Zero(t, sc.Keys["3"].LocalEpoch)

	for _, id := range []uint32{sc.Active.Storage, sc.Active.Raft} {
		_, err = encryption.BumpLocalEpoch(sidecarPath, id)
		require.NoError(t, err)
	}
	before, err := os.ReadFile(sidecarPath)
	require.NoError(t, err)
	require.NoError(t, recoverEncryption())
	after, err := os.ReadFile(sidecarPath)
	require.NoError(t, err)
	require.Equal(t, before, after, "recovery must preserve the ordinary startup epoch bumps")

	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, receipt)
	st, cfg := openEncryptedSnapshotTarget(t, dir, sidecarPath, owner, j, wrapper, true)
	defer func() { require.NoError(t, st.Close()) }()
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	commit := uint64(snapshotCrashIndex + 5)
	require.Equal(t, commit, coldStartApplied(prepared.disk))
	require.Equal(t, sc.RaftEnvelopeCutoverIndex, cfg.RaftCutoverIndex())
	_, _, applied, err := recoveredRawNodeForOpen(prepared)
	require.NoError(t, err)
	require.Equal(t, commit, applied)
	value, err := st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, []byte("candidate"), value)
}

func TestSelectedSnapshotEncryptionCrashChild(t *testing.T) {
	dir := os.Getenv(snapshotEncryptionCrashDirEnv)
	if dir == "" {
		t.Skip("requires the encrypted snapshot crash fixture")
	}
	afterWAL, err := strconv.ParseBool(os.Getenv("ELASTICKV_TEST_SNAPSHOT_ENCRYPTION_CRASH_AFTER_WAL"))
	require.NoError(t, err)
	wrapper, err := kek.NewFileWrapper(filepath.Join(dir, "kek"))
	require.NoError(t, err)
	var fixture mvccStartupFixture
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccSnapshotCrashFixtureFile, &fixture))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	j := mvccSnapshotCrashJournal(dir, fixture.Receipt)
	_, cfg := openEncryptedSnapshotTarget(t, dir, filepath.Join(dir, encryption.SidecarFilename), owner, j, wrapper, false)
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	fsm := cfg.StateMachine
	restorer, ok := fsm.(raftengine.SnapshotGenerationRestorer)
	require.True(t, ok)
	tail, ok := fsm.(raftengine.PendingSnapshotTailRestorer)
	require.True(t, ok)
	crash := encryptionPublicationCrashFSM{StateMachine: fsm, SnapshotGenerationRestorer: restorer,
		PendingSnapshotTailRestorer: tail, afterWAL: afterWAL}
	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName),
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: crash, raftCipher: cfg.RaftCipher, raftCutoverIndex: cfg.RaftCutoverIndex, nodeID: peer.NodeID,
	}
	term := j.current.Boundary.Term + 1
	entries := receivedEncryptionSuffix(t, wrapper, "")
	for i, entry := range entries {
		entry.Index, entry.Term = proto.Uint64(uint64(snapshotCrashIndex+i+1)), proto.Uint64(term)
	}
	commit := entries[len(entries)-1].GetIndex()
	require.NoError(t, e.installReceivedMVCCReady(etcdraft.Ready{
		Snapshot:  makeMVCCInstallSnapshot(t, dir, fixture.Activation, term),
		HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(commit)},
		Entries:   entries,
	}))
	t.Fatal("sidecar publication crash point was not reached")
}

func requireSnapshotEncryptionTamperRefused(t *testing.T, dir, sidecarPath string, recoverEncryption func() error) {
	t.Helper()
	fsmDir := filepath.Join(dir, "fsm.db")
	var g mvccSnapshotGeneration
	require.NoError(t, readMVCCWALJournalRecord(fsmDir, atomicdir.SnapshotGenerationFile, &g))
	require.NotNil(t, g.Encryption)
	original := g.Encryption.Sidecar
	var edited encryption.Sidecar
	require.NoError(t, json.Unmarshal(original, &edited))
	key := edited.Keys["3"]
	key.LocalEpoch++
	edited.Keys["3"] = key
	var err error
	g.Encryption.Sidecar, err = json.Marshal(edited)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(fsmDir, atomicdir.SnapshotGenerationFile, g))
	require.ErrorContains(t, recoverEncryption(), "invalid authenticated snapshot generation exchange")
	require.NoFileExists(t, sidecarPath)
	g.Encryption.Sidecar = original
	require.NoError(t, writeMVCCWALJournalRecord(fsmDir, atomicdir.SnapshotGenerationFile, g))
	// A forged candidate file in the selected directory has no authority.
	require.NoError(t, encryption.WriteSidecar(filepath.Join(fsmDir, ".received-tail-encryption.json"), &edited))
}

func openEncryptedSnapshotTarget(t *testing.T, dir, sidecarPath string, owner *RaftDirectoryOwnership, j *mvccWALJournal,
	wrapper kek.Wrapper, published bool,
) (store.MVCCStore, OpenConfig) {
	t.Helper()
	keys, cache := encryption.NewKeystore(), encryption.NewStateCache()
	if published {
		sc, err := encryption.ReadSidecar(sidecarPath)
		require.NoError(t, err)
		require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, wrapper, sc))
		cache.RefreshFromSidecar(sc)
	}
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"),
		store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 0), cache.ActiveStorageKeyID),
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive))
	require.NoError(t, err)
	registry, err := store.WriterRegistryFor(st)
	require.NoError(t, err)
	applier, err := encryption.NewApplier(registry, encryption.WithKEK(wrapper), encryption.WithKeystore(keys),
		encryption.WithSidecarPath(sidecarPath), encryption.WithStateCache(cache))
	require.NoError(t, err)
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, _ store.MVCCActivation, _ uint64) ([32]byte, error) {
		return j.current.Tag, nil
	})
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), verify, kv.WithEncryption(applier)), nil)
	cfg.directoryOwnership, cfg.mvccWALJournal, cfg.RaftCipher = owner, j, cipher
	cfg.RaftCutoverIndex = applier.SnapshotCandidateCutover
	return st, cfg
}
