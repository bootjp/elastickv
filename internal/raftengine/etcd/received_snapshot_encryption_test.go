package etcd

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type receivedEncryptionApplyObserver struct{ writes int }

func (o *receivedEncryptionApplyObserver) OnApply(pb.Op, []byte) { o.writes++ }

func TestNoJournalPipelineRejectsKVSnapshotBeforeWALAppend(t *testing.T) {
	fsm := kv.NewKvFSMWithHLC(store.NewMVCCStore(), kv.NewHLC())
	pipeline := &engineStoragePipeline{}
	plan := &pipelineSnapshotPlan{env: pipelineConfigurationEnvironment{fsm: fsm}}
	require.ErrorIs(t, pipeline.savePipelineReceivedSnapshot(plan), errMVCCSnapshotGenerationRequired)
	plan.env.fsm = struct {
		StateMachine
		raftengine.PendingSnapshotTailRestorer
	}{fsm, testutil.RequireType[raftengine.PendingSnapshotTailRestorer](t, fsm)}
	require.ErrorIs(t, pipeline.savePipelineReceivedSnapshot(plan), errMVCCSnapshotGenerationRequired)
}

func TestReceivedSnapshotCandidateEncryption(t *testing.T) {
	for _, failure := range []string{"", "invalid-suffix", "missing-storage-nonce-grant", "wal-publication", "sidecar-publication", "wrapper-installation"} {
		name := failure
		if name == "" {
			name = "publish"
		}
		t.Run(name, func(t *testing.T) { checkReceivedSnapshotCandidateEncryption(t, failure) })
	}
}

func checkReceivedSnapshotCandidateEncryption(t *testing.T, failure string) {
	t.Helper()
	const snapshotIndex, term = 8, 2
	source, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer source.Close()
	snap, err := kv.NewKvFSMWithHLC(source, kv.NewHLC()).Snapshot()
	require.NoError(t, err)
	var snapshot bytes.Buffer
	_, err = snap.WriteTo(&snapshot)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	dir := t.TempDir()
	sidecarPath := filepath.Join(dir, "keys.json")
	kekPath := filepath.Join(dir, "kek")
	require.NoError(t, os.WriteFile(kekPath, bytes.Repeat([]byte{7}, encryption.KeySize), 0600))
	wrapper, err := kek.NewFileWrapper(kekPath)
	require.NoError(t, err)
	keys := encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	cache := encryption.NewStateCache()
	target, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"),
		store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 0), cache.ActiveStorageKeyID),
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive))
	require.NoError(t, err)
	defer target.Close()
	require.NoError(t, target.PutAt(t.Context(), []byte("sentinel"), []byte("live"), 1, 0))
	registry, err := store.WriterRegistryFor(target)
	require.NoError(t, err)
	var cutover uint64
	walCalled := false
	wrapperErr := errors.New("test wrapper installation failed")
	prepareWrap := func(index uint64, key uint32, registered bool) (func(), error) {
		require.Equal(t, uint32(3), key)
		require.True(t, registered)
		require.False(t, walCalled)
		require.False(t, keys.Has(key))
		if failure == "wrapper-installation" {
			return nil, wrapperErr
		}
		return func() {
			require.True(t, walCalled)
			require.True(t, keys.Has(key))
			_, _, readErr := registry.GetRegistryRow(encryption.RegistryKey(key, 1))
			require.ErrorContains(t, readErr, "installing selected snapshot encryption and FSM runtime")
			cutover = index
		}, nil
	}
	applier, err := encryption.NewApplier(registry, encryption.WithKEK(wrapper), encryption.WithKeystore(keys),
		encryption.WithSidecarPath(sidecarPath), encryption.WithStateCache(cache), encryption.WithSnapshotRaftWrapPreparer(1, 1, prepareWrap))
	require.NoError(t, err)
	observer := &receivedEncryptionApplyObserver{}
	fsm := kv.NewKvFSMWithHLC(target, kv.NewHLC(), kv.WithEncryption(applier), kv.WithApplyObserver(observer))
	e := &Engine{fsm: fsm, raftCipher: cipher, raftCutoverIndex: func() uint64 {
		if cutover == 0 {
			return inertRaftCutoverIndex()
		}
		return cutover
	}}
	entries := receivedEncryptionSuffix(t, wrapper, failure)
	commit := entries[len(entries)-1].GetIndex()
	rd := etcdraft.Ready{Entries: entries, HardState: &raftpb.HardState{Commit: proto.Uint64(commit)},
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(snapshotIndex), Term: proto.Uint64(term)}}}
	assertLiveCryptoUntouched := func() {
		require.NoFileExists(t, sidecarPath)
		require.Zero(t, keys.Len())
		require.Zero(t, cache.SidecarRaftAppliedIndex())
		require.False(t, cache.StorageEnvelopeActive())
		require.Zero(t, cutover)
	}
	walFailure := errors.New("test WAL publication failed")
	err = testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, fsm).RestoreRaftSnapshotGenerationTail(
		bytes.NewReader(snapshot.Bytes()), snapshotIndex, commit, []byte("test-generation"), func(candidate StateMachine) error {
			var baseConfigurationIndex uint64
			err := e.applyReceivedCandidateTail(candidate, rd, nil, &baseConfigurationIndex, e.peers)
			assertLiveCryptoUntouched()
			return err
		}, func() error {
			walCalled = true
			assertLiveCryptoUntouched()
			if failure == "wal-publication" {
				return walFailure
			}
			if failure == "sidecar-publication" {
				return os.WriteFile(sidecarPath, []byte("{"), 0o600)
			}
			return nil
		})
	switch failure {
	case "wal-publication":
		assertLiveCryptoUntouched()
		require.True(t, walCalled)
		require.ErrorIs(t, err, walFailure)
		header := testutil.RequireType[interface{ RestoreSnapshotHeader(io.Reader) error }](t, fsm)
		require.ErrorContains(t, header.RestoreSnapshotHeader(bytes.NewReader(snapshot.Bytes())), "requires recovery before serving operations")
		_, readErr := target.GetAt(t.Context(), []byte("sentinel"), 1)
		require.ErrorContains(t, readErr, "requires recovery before serving operations")
		return
	case "sidecar-publication":
		require.True(t, walCalled)
		require.ErrorContains(t, err, "parse sidecar")
		_, readErr := target.GetAt(t.Context(), []byte("sentinel"), 1)
		require.ErrorContains(t, readErr, "requires recovery before serving operations")
		return
	case "wrapper-installation":
		require.ErrorIs(t, err, wrapperErr)
		require.False(t, walCalled)
		assertLiveCryptoUntouched()
		value, readErr := target.GetAt(t.Context(), []byte("sentinel"), 1)
		require.NoError(t, readErr)
		require.Equal(t, []byte("live"), value)
		return
	case "invalid-suffix", "missing-storage-nonce-grant":
		assertLiveCryptoUntouched()
		if failure == "missing-storage-nonce-grant" {
			require.ErrorContains(t, err, "verified MVCC restore nonce grant")
		} else {
			require.ErrorContains(t, err, "epoch")
		}
		require.False(t, walCalled)
		value, readErr := target.GetAt(t.Context(), []byte("sentinel"), 1)
		require.NoError(t, readErr)
		require.Equal(t, []byte("live"), value)
		_, present, readErr := registry.GetRegistryRow(encryption.RegistryKey(3, 1))
		require.NoError(t, readErr)
		require.False(t, present)
		return
	}

	require.NoError(t, err)
	require.True(t, walCalled)
	require.Equal(t, uint64(10), cutover)
	require.True(t, keys.Has(3))
	require.Equal(t, uint64(11), cache.SidecarRaftAppliedIndex())
	row, present, err := registry.GetRegistryRow(encryption.RegistryKey(3, 1))
	require.NoError(t, err)
	require.True(t, present)
	value, err := encryption.DecodeRegistryValue(row)
	require.NoError(t, err)
	require.Equal(t, uint16(1), value.LastSeenLocalEpoch)
	require.NoError(t, e.restoreReceivedVolatileTail(rd, nil))
	require.Zero(t, observer.writes, "the live duplicate pass must skip committed data entries")
	after, present, err := registry.GetRegistryRow(encryption.RegistryKey(3, 1))
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, row, after)
	stored, err := target.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, []byte("candidate"), stored)
	have, present, err := testutil.RequireType[raftengine.AppliedIndexReader](t, fsm).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, commit, have)
}

func receivedEncryptionSuffix(t *testing.T, wrapper kek.Wrapper, failure string) []*raftpb.Entry {
	t.Helper()
	keys := encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	wrapKey := func(id uint32) []byte {
		dek := bytes.Repeat([]byte{byte(id)}, encryption.KeySize)
		require.NoError(t, keys.Set(id, dek))
		wrapped, err := wrapper.Wrap(dek)
		require.NoError(t, err)
		return wrapped
	}
	nonces := encryption.NewDeterministicNonceFactory(1, 0)
	entry := func(index uint64, key uint32, data []byte) *raftpb.Entry {
		if key != 0 {
			nonce, err := nonces.Next()
			require.NoError(t, err)
			data, err = encryption.WrapRaftPayload(cipher, key, nonce[:], data)
			require.NoError(t, err)
		}
		return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(2), Data: encodeProposalEnvelope(1, data)}
	}
	reg := func(key uint32, epoch uint16) fsmwire.RegistrationPayload {
		return fsmwire.RegistrationPayload{DEKID: key, FullNodeID: 1, LocalEpoch: epoch}
	}
	bootstrap := fsmwire.EncodeBootstrap(fsmwire.BootstrapPayload{
		StorageDEKID: 1, WrappedStorage: wrapKey(1), RaftDEKID: 2, WrappedRaft: wrapKey(2),
	})
	cutover := fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: 2, ProposerRegistration: reg(2, 0),
	})
	rotate := fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubRotateDEK, Purpose: fsmwire.PurposeRaft, DEKID: 3, Wrapped: wrapKey(3), ProposerRegistration: reg(3, 0),
	})
	put := mvccSnapshotValueEntry(t, 13, 2, 3, "candidate")
	_, payload, ok := decodeProposalEnvelope(put.GetData())
	require.True(t, ok)
	entries := []*raftpb.Entry{entry(9, 0, append([]byte{fsmwire.OpBootstrap}, bootstrap...)),
		entry(10, 0, append([]byte{fsmwire.OpRotation}, cutover...)), entry(11, 2, append([]byte{fsmwire.OpRotation}, rotate...)),
		entry(12, 3, append([]byte{fsmwire.OpRegistration}, fsmwire.EncodeRegistration(reg(3, 1))...))}
	if failure == "missing-storage-nonce-grant" {
		enable := fsmwire.EncodeRotation(fsmwire.RotationPayload{SubTag: fsmwire.RotateSubEnableStorageEnvelope,
			Purpose: fsmwire.PurposeStorage, DEKID: 1, ProposerRegistration: reg(1, 0)})
		return append(entries, entry(13, 3, append([]byte{fsmwire.OpRotation}, enable...)), entry(14, 3, payload))
	}
	entries = append(entries, entry(13, 3, payload))
	if failure == "invalid-suffix" {
		entries = append(entries, entry(14, 3, append([]byte{fsmwire.OpRegistration}, fsmwire.EncodeRegistration(reg(3, 0))...)))
	}
	return entries
}
