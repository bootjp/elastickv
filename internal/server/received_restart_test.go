package server

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const restartPending = "received-snapshot.pending"

func removeRestartPreparation(t *testing.T, meta store.RaftControlMetadataStore, p kv.PreparedBootstrapActivation) {
	t.Helper()
	require.NoError(t, meta.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
		return kv.DeletePreparedBootstrapActivation(ctx, meta, p.Probe.Identity, p.ManifestDigest)
	}))
}

func requireRestartType[T any](t *testing.T, value any) T {
	t.Helper()
	result, ok := value.(T)
	require.True(t, ok, "restart fixture requires %T to implement %T", value, (*T)(nil))
	return result
}

type restartCut struct {
	Index, Term uint64
	Digest      [32]byte
}

func encryptedRestartArgs(f *bootstrapRotationE2EFixture) []string {
	return []string{"--raftId", "n1", "--address", f.group.Address, "--raftDataDir", f.base, "--raftBootstrapPeerConfigDir", f.configDir, "--healthAddress", "127.0.0.1:0", "--encryption-enabled", "--kekFile", f.kekPath, "--encryptionSidecarPath", f.sidecarPath}
}

func restartEncrypted(t *testing.T, f *bootstrapRotationE2EFixture, launch bool) ([]*clusterbootstrap.GroupRuntime, error) {
	t.Helper()
	groups := []noderuntime.GroupSpec{f.group}
	fs := flag.NewFlagSet("received-restart", flag.ContinueOnError)
	flags := RegisterFlags(fs)
	require.NoError(t, fs.Parse(encryptedRestartArgs(f)))
	if launch {
		return nil, Run(flags)
	}
	cfg := noderuntime.BootstrapConfig{PeerConfigDir: f.configDir, Encryption: flags.encryption.BootstrapRequest()}
	opens, err := prepareReceivedGroups("n1", f.base, groups, false, false, cfg)
	if err != nil {
		return nil, err
	}
	defer func() { require.NoError(t, opens.close()) }()
	wrapper, err := encryptionwiring.LoadKEKAfterPreNonceStartupGuards(1, opens[1].Native, flags.encryption, nil)
	if err != nil {
		return nil, err
	}
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, 1)
	runtimes, _, _, err := buildShardGroupsWithEncryptionWiring(opens, "n1", f.base, groups, 1, false, false, cfg, enablementFactory(), nil,
		kv.NewHLC(), wrapper, encryption.NewKeystore(), f.sidecarPath, true, kv.NewActiveTimestampTracker(), routes, nil)
	return runtimes, err
}

func (f *bootstrapRotationE2EFixture) restartDecryption(t *testing.T, sc *encryption.Sidecar) store.PebbleStoreOption {
	t.Helper()
	keys := encryption.NewKeystore()
	require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, f.wrapper, sc))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	return store.WithRecoveryDecryption(cipher)
}

func encryptedRestartImage(t *testing.T, f *bootstrapRotationE2EFixture, mode string, index uint64) []byte {
	t.Helper()
	opens, err := prepareReceivedGroups("n1", f.base, []noderuntime.GroupSpec{f.group}, false, false, noderuntime.BootstrapConfig{PeerConfigDir: f.configDir})
	require.NoError(t, err)
	payload, present, err := opens[1].Native.Payload()
	require.NoError(t, err)
	require.True(t, present)
	var header [10]byte
	_, err = io.ReadFull(payload, header[:])
	require.NoError(t, err)
	require.Equal(t, "EKVTHLC2", string(header[:8]))
	extension := make([]byte, binary.BigEndian.Uint16(header[8:]))
	_, err = io.ReadFull(payload, extension)
	require.NoError(t, err)
	require.NoError(t, opens.close())
	sc, err := encryption.ReadSidecar(f.sidecarPath)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "candidate")
	require.NoError(t, os.CopyFS(path, os.DirFS(filepath.Join(f.dir, "fsm.db"))))
	st, err := store.NewPebbleStore(path, f.restartDecryption(t, sc))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(index))
	switch mode {
	case "missing-policy", "receipt-only", "generation":
		changeRestartPolicy(t, st, f.manifest.Identity, mode)
	case "checkpoint":
		// A durable checkpoint newer than the header and covered by the
		// marker passes the header-only comparison. Full Restore must fail.
		require.Equal(t, "EKVENCP1", string(extension[16:24]))
		cp, ok, err := requireRestartType[encryptionwiring.BootstrapEncryptionProjectionStore](t, st).LoadEncryptionSnapshotCheckpoint()
		require.NoError(t, err)
		require.True(t, ok)
		require.Greater(t, cp.Index, uint64(1))
		binary.BigEndian.PutUint64(extension[24:32], cp.Index-1)
	case "epoch", "collision":
		reg, err := store.WriterRegistryFor(st)
		require.NoError(t, err)
		key := encryption.RegistryKey(sc.Active.Storage, encryption.NodeID16(f.config.Local.Member))
		raw, present, err := reg.GetRegistryRow(key)
		require.NoError(t, err)
		require.True(t, present)
		row, err := encryption.DecodeRegistryValue(raw)
		require.NoError(t, err)
		if mode == "epoch" {
			row.LastSeenLocalEpoch = sc.Keys[fmt.Sprint(sc.Active.Storage)].LocalEpoch + 1
		} else {
			row.FullNodeID ^= 1 << 16
		}
		require.NoError(t, reg.SetRegistryRow(key, encryption.EncodeRegistryValue(row)))
	case "source", "wrong-preparation-no-artifact":
		meta := requireRestartType[store.RaftControlMetadataStore](t, st)
		prepared, err := kv.ReadPreparedBootstrapActivation(t.Context(), meta, f.manifest.Identity)
		require.NoError(t, err)
		removeRestartPreparation(t, meta, prepared)
		prepared.Manifest = nil // Craft the historical probe-only encoding for this recovery fault.
		if mode == "source" {
			prepared.Probe.Evidence.NativeStateDigest[0] ^= 1
			prepared.Probe, err = raftbootstrap.SignBaselineProbe(prepared.Probe, requireRestartType[crypto.Signer](t, f.config.ClientTLS.Certificates[0].PrivateKey))
			require.NoError(t, err)
		} else {
			prepared.ManifestDigest[0] ^= 1
		}
		require.NoError(t, kv.StagePreparedBootstrapActivation(t.Context(), meta, f.manifest.Identity, prepared))
	}
	s, err := st.Snapshot()
	require.NoError(t, err)
	var b bytes.Buffer
	b.Write(header[:])
	b.Write(extension)
	_, err = s.WriteTo(&b)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	return b.Bytes()
}

type restartFailure struct {
	wantErr     error
	wantMessage string
}

func (failure restartFailure) check(t *testing.T, err error) {
	t.Helper()
	if failure.wantErr != nil {
		require.ErrorIs(t, err, failure.wantErr)
	}
	if failure.wantMessage != "" {
		require.ErrorContains(t, err, failure.wantMessage)
	}
}

type encryptedRestartCase struct {
	mode           string
	noArtifact     bool
	launch         bool
	preBumpFailure bool
	failure        *restartFailure
}

func TestReceivedRestartEncryptedKV(t *testing.T) {
	for _, tc := range []encryptedRestartCase{
		{mode: "prepared"},
		{mode: "prepared-no-artifact", noArtifact: true, launch: true},
		{mode: "prepared-no-artifact-reopen", noArtifact: true},
		{mode: "token-no-artifact", noArtifact: true, launch: true},
		{mode: "marker-ahead", preBumpFailure: true, failure: &restartFailure{}},
		{mode: "cutover", preBumpFailure: true, failure: &restartFailure{wantErr: encryption.ErrEnvelopeCutoverDivergence}},
		{mode: "existing-epoch", preBumpFailure: true, failure: &restartFailure{wantErr: encryption.ErrLocalEpochRollback}},
		{mode: "checkpoint", preBumpFailure: true, failure: &restartFailure{wantMessage: "physical snapshot header and FSM record disagree"}},
		{mode: "epoch", preBumpFailure: true, failure: &restartFailure{wantErr: encryption.ErrLocalEpochRollback}},
		{mode: "collision", preBumpFailure: true, failure: &restartFailure{wantErr: encryption.ErrLocalEpochRollback, wantMessage: "nonce-prefix collision"}},
		{mode: "source", failure: &restartFailure{wantErr: raftbootstrap.ErrInconsistent}},
		{mode: "wrong-preparation-no-artifact", noArtifact: true, failure: &restartFailure{wantErr: etcd.ErrWALIdentity}},
	} {
		t.Run(tc.mode, func(t *testing.T) { checkEncryptedRestart(t, tc) })
	}
}

func writeEncryptedRestartCut(t *testing.T, f *bootstrapRotationE2EFixture, mode string, index uint64) (kv.PreparedBootstrapActivation, uint64) {
	t.Helper()
	image := encryptedRestartImage(t, f, mode, index)
	if mode == "cutover" {
		binary.BigEndian.PutUint64(image[18:26], index)
	}
	st, err := store.NewPebbleStore(filepath.Join(f.dir, "fsm.db"))
	require.NoError(t, err)
	if mode == "existing-epoch" {
		reg, err := store.WriterRegistryFor(st)
		require.NoError(t, err)
		sc, err := encryption.ReadSidecar(f.sidecarPath)
		require.NoError(t, err)
		epoch := sc.Keys[fmt.Sprint(sc.Active.Storage)].LocalEpoch + 1
		require.NoError(t, reg.SetRegistryRow(encryption.RegistryKey(sc.Active.Storage, encryption.NodeID16(f.config.Local.Member)),
			encryption.EncodeRegistryValue(encryption.RegistryValue{FullNodeID: f.config.Local.Member, FirstSeenLocalEpoch: epoch, LastSeenLocalEpoch: epoch})))
	}
	meta := requireRestartType[store.RaftControlMetadataStore](t, st)
	prepared, err := kv.ReadPreparedBootstrapActivation(t.Context(), meta, f.manifest.Identity)
	require.NoError(t, err)
	removeRestartPreparation(t, meta, prepared)
	marker := index
	if mode == "marker-ahead" {
		marker++
	}
	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(marker))
	require.NoError(t, st.Close())
	token := mode == "token-no-artifact"
	writeInterruptedCut(t, f.dir, 1, index, f.manifest.Configuration.Index, image, token)
	return prepared, marker
}

func checkEncryptedRestart(t *testing.T, tc encryptedRestartCase) {
	t.Helper()
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	index := f.manifest.CommitIndex + 10
	prepared, marker := writeEncryptedRestartCut(t, f, tc.mode, index)
	if tc.noArtifact {
		setRestartActivation(t, filepath.Join(f.configDir, "group-1.json"), "")
	}
	before, err := os.ReadFile(f.sidecarPath)
	require.NoError(t, err)
	record, err := os.ReadFile(filepath.Join(f.dir, restartPending))
	require.NoError(t, err)
	if tc.launch {
		launchThroughReceivedCompletion(t, f.dir, index, encryptedRestartArgs(f))
	}
	for attempt := range 2 {
		runtimes, err := restartEncrypted(t, f, attempt == 1 && tc.failure != nil)
		if len(runtimes) > 0 {
			defer closeRaftGroupRuntimes(runtimes)
			defer runtimes[0].BootstrapDomain.Admission.Close()
		}
		if tc.failure == nil {
			require.NoError(t, err)
			rt := runtimes[0]
			got, err := kv.ReadPreparedBootstrapActivation(t.Context(), requireRestartType[store.RaftControlMetadataStore](t, rt.Store), f.manifest.Identity)
			require.NoError(t, err)
			require.Equal(t, prepared, got)
			require.Equal(t, f.manifest.Configuration.Index, rt.Engine.Status().ConfigurationIndex)
			value, err := rt.Store.GetAt(t.Context(), []byte("legacy-key"), ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, "original-value", string(value))
			require.False(t, rt.PublicReady())
			require.NoFileExists(t, filepath.Join(f.dir, restartPending))
			closeRaftGroupRuntimes(runtimes)
			rt.BootstrapDomain.Admission.Close()
			continue
		}
		tc.failure.check(t, err)
		if tc.mode == "marker-ahead" {
			require.ErrorContains(t, err, fmt.Sprintf("durable applied index %d exceeds recovered commit %d", marker, index))
		}
		require.Nil(t, runtimes)
		after, err := os.ReadFile(filepath.Join(f.dir, restartPending))
		require.NoError(t, err)
		require.Equal(t, record, after)
		if tc.preBumpFailure {
			current, err := os.ReadFile(f.sidecarPath)
			require.NoError(t, err)
			require.Equal(t, before, current, "pre-bump failure must preserve every sidecar byte")
		}
	}
}

func TestDirectEncryptedBuilderRejectsCutoverBeforeBump(t *testing.T) {
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	index := f.manifest.CommitIndex + 10
	image := encryptedRestartImage(t, f, "cutover", index)
	binary.BigEndian.PutUint64(image[18:26], index)
	writeInterruptedCut(t, f.dir, 1, index, f.manifest.Configuration.Index, image, false)
	before, err := os.ReadFile(f.sidecarPath)
	require.NoError(t, err)
	tracker := kv.NewActiveTimestampTracker()
	defer tracker.Close()
	runtimes, _, _, err := buildShardGroupsWithEncryptionWiring(nil, "n1", f.base, []noderuntime.GroupSpec{f.group}, 1, false, false,
		noderuntime.BootstrapConfig{PeerConfigDir: f.configDir, Encryption: noderuntime.BootstrapEncryptionRequest{Configured: true}},
		enablementFactory(), nil, kv.NewHLC(), f.wrapper, encryption.NewKeystore(), f.sidecarPath, true, tracker, distribution.NewEngine(), nil)
	defer closeRaftGroupRuntimes(runtimes)
	require.ErrorIs(t, err, encryption.ErrEnvelopeCutoverDivergence)
	after, err := os.ReadFile(f.sidecarPath)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.FileExists(t, filepath.Join(f.dir, restartPending))
}

type pendingInstallObserver struct {
	raftengine.Factory
	t *testing.T
}

func (o pendingInstallObserver) Create(cfg raftengine.FactoryConfig) (*raftengine.FactoryResult, error) {
	path := filepath.Join(cfg.DataDir, "fsm.db")
	before, err := os.Open(path)
	require.NoError(o.t, err)
	defer before.Close() // keep the installed inode distinct even after unlink
	installed, err := before.Stat()
	require.NoError(o.t, err)
	require.FileExists(o.t, filepath.Join(cfg.DataDir, restartPending))
	result, err := o.Factory.Create(cfg)
	if err != nil {
		return nil, err
	}
	completed, err := os.Stat(path)
	require.NoError(o.t, err)
	require.NoFileExists(o.t, filepath.Join(cfg.DataDir, restartPending))
	if !os.SameFile(installed, completed) {
		o.t.Error("native completion replaced the builder-installed database a second time")
	}
	return result, nil
}

func TestColdBuilderInstallsPendingImageOnce(t *testing.T) {
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	group := noderuntime.GroupSpec{ID: 1, Address: "127.0.0.1:6001"}
	builder := shardGroupBuilder{raftID: "n1", raftDir: t.TempDir(), bootstrap: true, factory: enablementFactory(),
		clock: kv.NewHLC(), readTracker: kv.NewActiveTimestampTracker(), routeEngine: distribution.NewEngine()}
	defer builder.readTracker.Close()
	rt, _, err := builder.build(group)
	require.NoError(t, err)
	t.Cleanup(rt.Close)
	enablementLegacyPut(t, rt.Engine, 32, "selected", "value")
	cut := rt.Engine.Status().AppliedIndex
	require.Eventually(t, func() bool { return rt.Engine.Status().LastSnapshotIndex >= cut }, enablementE2EWait, bootstrapE2EWaitInterval)
	image := snapshotBody(t, rt.StateMachine)
	floor := rt.Engine.Status().ConfigurationIndex
	rt.Close()
	dir := noderuntime.GroupDataDir(builder.raftDir, builder.raftID, group.ID, false)
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), []byte("predecessor-only"), []byte("old"), 33, 0))
	require.NoError(t, st.Close())
	writeInterruptedCut(t, dir, group.ID, cut+10, floor, image, false)
	builder.bootstrap = false
	builder.factory = pendingInstallObserver{enablementFactory(), t}
	rt, _, err = builder.build(group)
	require.NoError(t, err)
	defer rt.Close()
	_, err = rt.Store.GetAt(t.Context(), []byte("predecessor-only"), 33)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	got, err := rt.Store.GetAt(t.Context(), []byte("selected"), 32)
	require.NoError(t, err)
	require.Equal(t, "value", string(got))
}

func setRestartActivation(t *testing.T, path, artifact string) {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	var raw clusterbootstrap.BootstrapPeerJSON
	require.NoError(t, json.Unmarshal(b, &raw))
	raw.ActivationFile = artifact
	b, err = json.Marshal(raw)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, b, 0600))
}

func TestReceivedRestartActivatedEncryptedKV(t *testing.T) {
	smallRestartWAL(t)
	if os.Getenv("ELASTICKV_RECEIVED_RESTART_CHILD") == "1" {
		require.NoError(t, flag.CommandLine.Parse(flag.Args()))
		// The recovery-only TSO fixture shares a signed address across groups.
		// Hold the launcher before listener startup until the parent kills it.
		require.NoError(t, runWithRecoveryBarrier(cliFlags, func() {
			<-time.After(enablementE2EWait)
			t.Fatal("parent did not kill the recovered launcher")
		}))
		return
	}
	t.Run("fresh-owners", func(t *testing.T) { checkActivatedEncryptedRestart(t, false) })
	t.Run("killed-launcher", func(t *testing.T) { checkActivatedEncryptedRestart(t, true) })
}

func checkActivatedEncryptedRestart(t *testing.T, kill bool) {
	t.Helper()
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	node := f.protected(t)
	ctx, cancel := context.WithTimeout(t.Context(), enablementE2EWait)
	defer cancel()
	key := []byte("received-business")
	_, err := node.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: []byte("encrypted-value")}}})
	require.NoError(t, err)
	node.read(t, string(key), "encrypted-value")
	cut := node.runtime.Engine.Status().AppliedIndex
	policy, err := kv.LoadAppliedBootstrapPolicy(ctx, node.runtime.Store, f.manifest.Identity, cut)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return node.runtime.Engine.Status().LastSnapshotIndex >= cut }, enablementE2EWait, bootstrapE2EWaitInterval)
	node.close()
	index := cut + 10
	image := encryptedRestartImage(t, f, "activated", index)
	f.requireEncryptedBusinessKey(t, key)
	sc, err := encryption.ReadSidecar(f.sidecarPath)
	require.NoError(t, err)
	st, err := store.NewPebbleStore(filepath.Join(f.dir, "fsm.db"), f.restartDecryption(t, sc))
	require.NoError(t, err)
	meta := requireRestartType[store.RaftControlMetadataStore](t, st)
	prepared, err := kv.ReadPreparedBootstrapActivation(t.Context(), meta, f.manifest.Identity)
	require.NoError(t, err)
	removeRestartPreparation(t, meta, prepared)
	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(index))
	require.NoError(t, st.Close())
	writeInterruptedCut(t, f.dir, 1, index, f.manifest.Configuration.Index, image, false)
	if kill {
		launchThroughReceivedCompletion(t, f.dir, index, encryptedRestartArgs(f))
	}
	for range 2 {
		runtimes, err := restartEncrypted(t, f, false)
		require.NoError(t, err)
		func() {
			defer closeRaftGroupRuntimes(runtimes)
			rt := runtimes[0]
			defer rt.BootstrapDomain.Admission.Close()
			require.NoFileExists(t, filepath.Join(f.dir, restartPending))
			require.GreaterOrEqual(t, rt.Engine.Status().AppliedIndex, index)
			require.Equal(t, f.manifest.Configuration.Index, rt.Engine.Status().ConfigurationIndex)
			actual, err := kv.LoadAppliedBootstrapPolicy(t.Context(), rt.Store, f.manifest.Identity, rt.Engine.Status().AppliedIndex)
			require.NoError(t, err)
			require.Equal(t, policy, actual)
			got, err := kv.ReadPreparedBootstrapActivation(t.Context(), requireRestartType[store.RaftControlMetadataStore](t, rt.Store), f.manifest.Identity)
			require.NoError(t, err)
			require.Equal(t, prepared, got)
			value, err := rt.Store.GetAt(t.Context(), key, ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, "encrypted-value", string(value))
			require.False(t, rt.PublicReady())
		}()
	}
}

// Kill a real launcher after it has removed the selected pending record.
// Reopening in the parent checks the resulting state without a clean Close.
func launchThroughReceivedCompletion(t *testing.T, dir string, index uint64, args []string) {
	t.Helper()
	path := filepath.Join(dir, restartPending)
	require.FileExists(t, path)
	exe, err := os.Executable()
	require.NoError(t, err)
	childArgs := []string{"-test.run=^TestReceivedRestartActivatedEncryptedKV$", "--", "--redisAddress=127.0.0.1:0", "--dynamoAddress=127.0.0.1:0", "--metricsAddress=127.0.0.1:0"}
	cmd := exec.CommandContext(t.Context(), exe, append(childArgs, args...)...)
	cmd.Env = append(os.Environ(), "ELASTICKV_RECEIVED_RESTART_CHILD=1")
	log, err := os.CreateTemp(t.TempDir(), "launcher-*.log")
	require.NoError(t, err)
	defer log.Close()
	t.Cleanup(func() {
		if t.Failed() {
			output, err := os.ReadFile(log.Name())
			require.NoError(t, err)
			t.Log(string(output))
		}
	})
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	var exitErr error
	go func() { exitErr = cmd.Wait(); close(done) }()
	defer func() {
		_ = cmd.Process.Kill()
		<-done
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		if os.IsNotExist(err) {
			return true
		}
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, enablementE2EWait, bootstrapE2EWaitInterval)
	require.NoFileExists(t, path)
	require.NoError(t, cmd.Process.Kill())
	<-done
	var terminated *exec.ExitError
	require.ErrorAs(t, exitErr, &terminated)
	require.Equal(t, syscall.SIGKILL, requireRestartType[syscall.WaitStatus](t, terminated.Sys()).Signal())
	checkReceivedDiskAfterKill(t, dir, index)
}

func checkReceivedDiskAfterKill(t *testing.T, dir string, index uint64) {
	t.Helper()
	valid, err := wal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(dir, "wal"))
	require.NoError(t, err)
	descriptors, err := filepath.Glob(filepath.Join(dir, "snap", "*.snap"))
	require.NoError(t, err)
	var selected *walpb.Snapshot
	var indices []uint64
	for _, record := range valid {
		indices = append(indices, record.GetIndex())
		if selected != nil && selected.GetIndex() >= record.GetIndex() {
			continue
		}
		path := filepath.Join(dir, "snap", fmt.Sprintf("%016x-%016x.snap", record.GetTerm(), record.GetIndex()))
		if _, err := os.Stat(path); os.IsNotExist(err) {
			continue
		}
		image, err := snap.Read(zap.NewNop(), path)
		require.NoError(t, err)
		require.Equal(t, record.GetIndex(), image.GetMetadata().GetIndex())
		require.Equal(t, record.GetTerm(), image.GetMetadata().GetTerm())
		selected = record
	}
	require.NotNil(t, selected)
	require.GreaterOrEqual(t, selected.GetIndex(), index, "WAL-valid indices %v, available descriptors %v", indices, descriptors)
	w, err := wal.OpenForRead(zap.NewNop(), filepath.Join(dir, "wal"), selected)
	require.NoError(t, err)
	_, hard, _, err := w.ReadAll()
	require.NoError(t, err)
	require.GreaterOrEqual(t, hard.GetCommit(), index)
}

func descriptorCut(t *testing.T, s *raftpb.Snapshot) restartCut {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(s)
	require.NoError(t, err)
	return restartCut{s.GetMetadata().GetIndex(), s.GetMetadata().GetTerm(), sha256.Sum256(b)}
}

// Write the selected, pre-completion disk cut independently of the launcher's
// recovery path. Use the real migrated WAL metadata, snapshot and inventory.
// These single-member fixtures retain the complete, unreplaced entry sequence.
func writeInterruptedCut(t *testing.T, dir string, group, index, floor uint64, payload []byte, token bool) {
	t.Helper()
	writeInterruptedCutTerm(t, dir, group, index, floor, payload, token, 0)
}
func writeInterruptedCutTerm(t *testing.T, dir string, group, index, floor uint64, payload []byte, token bool, snapshotTerm uint64) {
	t.Helper()
	logger := zap.NewNop()
	walDir := filepath.Join(dir, "wal")
	snapshots := snap.New(logger, filepath.Join(dir, "snap"))
	valid, err := wal.ValidSnapshotEntries(logger, walDir)
	require.NoError(t, err)
	old, err := snapshots.LoadNewestAvailable(valid)
	require.NoError(t, err)
	var genesis *walpb.Snapshot
	for _, record := range valid {
		if record.GetIndex() == 1 {
			genesis = record
			break
		}
	}
	require.NotNil(t, genesis)
	w, err := wal.Open(logger, walDir, genesis)
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	metadata, hard, entries, err := w.ReadAll()
	require.NoError(t, err)
	require.Greater(t, index, hard.GetCommit())
	sequence := sha256.New()
	for _, e := range entries {
		frame := binary.BigEndian.AppendUint64(nil, e.GetIndex())
		frame = binary.BigEndian.AppendUint64(frame, e.GetTerm())
		frame = append(frame, byte(e.GetType()))
		sum := sha256.Sum256(e.GetData())
		frame = append(frame, sum[:]...)
		unknown := e.ProtoReflect().GetUnknown()
		frame = binary.BigEndian.AppendUint64(frame, uint64(len(unknown)))
		sequence.Write(append(frame, unknown...))
	}
	peers, present, err := etcd.LoadPersistedPeers(dir)
	require.NoError(t, err)
	require.True(t, present)
	require.Len(t, peers, 1)
	term := hard.GetTerm() + 1
	if snapshotTerm == 0 {
		snapshotTerm = term
	}
	candidate := &raftpb.Snapshot{Data: payload, Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(snapshotTerm), ConfState: old.Metadata.ConfState}}
	if token {
		crc := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
		path := filepath.Join(dir, "fsm-snap", fmt.Sprintf("%016x.fsm", index))
		require.NoError(t, os.WriteFile(path, binary.BigEndian.AppendUint32(payload, crc), 0600))
		candidate.Data = binary.BigEndian.AppendUint64([]byte("EKVT\x01"), index)
		candidate.Data = binary.BigEndian.AppendUint32(candidate.Data, crc)
	}
	nonce := "00000000000000000000000000000001"
	record := struct {
		Version                              uint32
		Group, Node                          uint64
		Member, Address                      string
		Metadata                             []byte
		Before, After                        restartCut
		BeforeCommit, BeforeTerm, BeforeVote uint64
		Term, Vote, Floor                    uint64
		PayloadSHA, BeforeEntriesSHA         [32]byte
		Size                                 int64
		Token                                bool
		Peers                                []etcd.Peer
		Nonce, Descriptor, Sibling           string
		Replace                              bool
	}{Version: 1, Group: group, Node: peers[0].NodeID, Member: peers[0].ID, Address: peers[0].Address,
		Metadata: metadata, Before: descriptorCut(t, old), After: descriptorCut(t, candidate),
		BeforeCommit: hard.GetCommit(), BeforeTerm: hard.GetTerm(), BeforeVote: hard.GetVote(),
		Term: term, Floor: floor, PayloadSHA: sha256.Sum256(payload), BeforeEntriesSHA: [32]byte(sequence.Sum(nil)), Size: int64(len(payload)),
		Peers: peers, Token: token, Nonce: nonce, Descriptor: fmt.Sprintf("%016x-%016x.snap", snapshotTerm, index), Sibling: "received-wal-" + nonce}
	body, err := json.Marshal(record)
	require.NoError(t, err)
	hash := sha256.Sum256(body)
	require.NoError(t, os.WriteFile(filepath.Join(dir, restartPending), append(body, hash[:]...), 0600))
	require.NoError(t, snapshots.SaveSnap(candidate))
	require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: candidate.Metadata.Index, Term: candidate.Metadata.Term, ConfState: candidate.Metadata.ConfState}))
	require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(index), Term: proto.Uint64(term)}, nil))
	require.NoError(t, w.Sync())
}

func smallRestartWAL(t *testing.T) {
	t.Helper()
	previous := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 128 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = previous })
}

func snapshotBody(t *testing.T, source interface {
	Snapshot() (raftengine.Snapshot, error)
}) []byte {
	t.Helper()
	s, err := source.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = s.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	return image.Bytes()
}

type tsoRestartCase struct {
	mode           string
	activate       bool
	corruptReceipt bool
	launch         bool
	failure        *restartFailure
}

func TestTSOPreparedSnapshotRecoversCommittedActivationTail(t *testing.T) {
	smallRestartWAL(t)
	base, profile, manifest, configs := prepareTSOEnablementProfile(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
	dir := noderuntime.GroupDataDir(base, "n1", 0, true)
	st, err := store.NewPebbleStore(filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName))
	require.NoError(t, err)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, manifest.Identity)
	require.NoError(t, err)
	image := snapshotBody(t, sm)
	require.NoError(t, st.Close())

	// Install the same durable cut a follower retains after receiving a
	// snapshot: bound WAL metadata, the checkpoint, and no preceding entries.
	logger := zap.NewNop()
	path := filepath.Join(dir, "wal")
	cuts, err := wal.ValidSnapshotEntries(logger, path)
	require.NoError(t, err)
	old, err := wal.Open(logger, path, cuts[len(cuts)-1])
	require.NoError(t, err)
	metadata, hard, _, err := old.ReadAll()
	require.NoError(t, err)
	require.NoError(t, old.Close())
	require.Equal(t, manifest.CommitIndex, hard.GetCommit())
	require.NoError(t, os.Rename(path, filepath.Join(t.TempDir(), "original-wal")))
	cut := &walpb.Snapshot{Index: proto.Uint64(manifest.CommitIndex), Term: proto.Uint64(manifest.CommitTerm),
		ConfState: &raftpb.ConfState{Voters: manifest.Configuration.State.Voters}}
	require.NoError(t, snap.New(logger, filepath.Join(dir, "snap")).SaveSnap(&raftpb.Snapshot{Data: image,
		Metadata: &raftpb.SnapshotMetadata{Index: cut.Index, Term: cut.Term, ConfState: cut.ConfState}}))
	w, err := wal.Create(logger, path, metadata)
	require.NoError(t, err)
	require.NoError(t, w.SaveSnapshot(cut))
	require.NoError(t, w.Save(hard, nil))
	require.NoError(t, w.Close())

	node := tsoEnablementStart(t, base, configs, profile)
	active := tsoEnablementCapture(t, node).policies[0]
	require.Greater(t, active.ActivationIndex, manifest.CommitIndex)
	slot := append([]byte(store.RaftControlReceiptKeyPrefix), manifest.Identity.Cluster[:]...)
	slot = binary.BigEndian.AppendUint64(slot, manifest.Identity.Group)
	slot = binary.BigEndian.AppendUint64(slot, active.ActivationIndex)
	readReceipt := func(n *tsoEnablementNode) []byte {
		rows := requireRestartType[kv.BootstrapMetadataReader](t, n.runtimes[0].Store)
		raw, err := rows.ReadRaftControlMetadata(t.Context(), slot)
		require.NoError(t, err)
		return raw
	}
	receipt := readReceipt(node)
	node.close()
	node = tsoEnablementStart(t, base, configs, profile)
	require.Equal(t, active, tsoEnablementCapture(t, node).policies[0])
	require.Equal(t, receipt, readReceipt(node))
	node.close()
}

func TestOrdinaryProtectedTSOCommittedTail(t *testing.T) {
	smallRestartWAL(t)
	for _, tc := range []struct {
		name      string
		committed uint64
	}{{"matched", 120}, {"below-retained", 110}} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			id := multiEnablementIdentities(t, base)[0]
			peer := seedTSOReceivePeer(t, base, id, "ordinary", 10)
			dir := peer.spec.Dir
			path := filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName)
			st, err := store.NewPebbleStore(path)
			require.NoError(t, err)
			sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, peer.spec.Intent.Identity)
			require.NoError(t, err)
			allocation := func(n uint64) []byte { return binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), n) }
			require.Nil(t, sm.ApplyWithControl(t.Context(), 11, allocation(120), nil))
			retained, err := store.ProbeBootstrapBaseline(t.Context(), st)
			require.NoError(t, err)
			require.NoError(t, st.Close())
			withPortableWAL(t, dir, func(w *wal.WAL, hard *raftpb.HardState) {
				hard.Commit = proto.Uint64(11)
				entry := &raftpb.Entry{Index: hard.Commit, Term: hard.Term, Type: raftpb.EntryNormal.Enum(), Data: append(binary.BigEndian.AppendUint64([]byte{1}, 1), allocation(tc.committed)...)}
				require.NoError(t, w.Save(hard, []*raftpb.Entry{entry}))
			})
			for range 2 {
				require.NoFileExists(t, filepath.Join(dir, restartPending))
				node, err := peer.tryOpen(t)
				if tc.committed == 120 {
					require.NoError(t, err)
					require.EqualValues(t, 11, node.Engine.Status().AppliedIndex)
					node.Close()
				} else {
					require.ErrorIs(t, err, kv.ErrTSODurableBacking)
					require.Nil(t, node)
				}
				st, err := store.NewPebbleStore(path)
				require.NoError(t, err)
				sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, peer.spec.Intent.Identity)
				require.NoError(t, err)
				require.EqualValues(t, 120, sm.AllocationFloor())
				if tc.committed < 120 {
					result, err := store.ProbeBootstrapBaseline(t.Context(), st)
					require.NoError(t, err)
					require.Equal(t, retained.DataDigest, result.DataDigest)
				}
				require.NoError(t, st.Close())
			}
		})
	}
}

func TestProtectedTSOReceivePreflight(t *testing.T) {
	smallRestartWAL(t)
	for _, mode := range []string{"lost-protocol", "first-activation", "configuration", "ceiling", "pending-to-active", "wrong-baseline", "missing-watermark-receipt"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			ids := multiEnablementIdentities(t, base)
			sender := seedTSOReceivePeer(t, base, ids[0], mode, 5)
			receiver := seedTSOReceivePeer(t, base, ids[1], mode, 5)
			a := sender.open(t)
			b := receiver.open(t)
			const cut = 10
			image := tsoPreflightCandidate(t, b.StateMachine, receiver.spec.Intent.Identity, cut, mode, 100)
			before, err := store.ProbeBootstrapBaseline(t.Context(), b.Store)
			require.NoError(t, err)
			dispatchTSOReceive(t, a, b, ids[1].listener, image, cut)
			engine := requireRestartType[interface{ Err() error }](t, b.Engine)
			accept := mode == "pending-to-active"
			require.Eventually(t, func() bool { return b.Engine.Status().AppliedIndex >= cut || engine.Err() != nil }, enablementE2EWait, time.Millisecond)
			if accept {
				require.NoError(t, engine.Err())
			} else {
				if mode == "wrong-baseline" {
					require.ErrorIs(t, engine.Err(), raftbootstrap.ErrInconsistent)
				} else {
					require.ErrorIs(t, engine.Err(), kv.ErrTSODurableBacking)
				}
				now, err := store.ProbeBootstrapBaseline(t.Context(), b.Store)
				require.NoError(t, err)
				require.Equal(t, before.DataDigest, now.DataDigest)
			}
			b.Close()
			require.NoFileExists(t, filepath.Join(receiver.spec.Dir, restartPending))
			want := uint64(5)
			if accept {
				want = cut
			}
			checkTSOReceiveWAL(t, receiver.spec.Dir, want, want)
			for range 2 {
				node := receiver.open(t)
				state, err := kv.NewDurableTSOStateMachine(nil, requireRestartType[kv.TSODurableBacking](t, node.Store))
				require.NoError(t, err)
				require.Equal(t, mode == "lost-protocol" || accept, state.PhaseDActive())
				require.Equal(t, receiver.allocation, state.AllocationFloor())
				if mode == "lost-protocol" || accept {
					require.EqualValues(t, 100, state.PrepareEvidenceProtocolFloor())
				}
				node.Close()
			}
		})
	}
}

type tsoReceivePeer struct {
	base, id   string
	spec       *clusterbootstrap.GroupBootstrapSpec
	servers    []raftengine.Server
	allocation uint64
}

func (p tsoReceivePeer) open(t *testing.T) *clusterbootstrap.GroupRuntime {
	t.Helper()
	rt, err := p.tryOpen(t)
	require.NoError(t, err)
	return rt
}

func (p tsoReceivePeer) tryOpen(t *testing.T) (*clusterbootstrap.GroupRuntime, error) {
	t.Helper()
	group := noderuntime.GroupSpec{ID: 0, Address: p.spec.Config.Local.Address}
	domain, err := clusterbootstrap.NewBootstrapDomain(p.spec.Intent.Identity.Cluster, []noderuntime.GroupSpec{group, {ID: 1}}, noderuntime.BootstrapEncryptionRequest{})
	require.NoError(t, err)
	t.Cleanup(domain.Admission.Close)
	p.spec.Domain = domain
	factory := etcd.NewFactory(etcd.FactoryConfig{TickInterval: time.Hour})
	rt, _, err := clusterbootstrap.BuildProtectedDedicatedTSOGroup(p.id, group, p.base, true, false, false, p.servers, nil, factory, kv.NewHLC(), nil, p.spec, domain, nil, nil)
	if rt != nil {
		t.Cleanup(rt.Close)
	}
	return rt, err
}

func seedTSOReceivePeer(t *testing.T, base string, id *multiEnablementIdentity, mode string, index uint64) tsoReceivePeer {
	t.Helper()
	for i := range id.raw.Members {
		id.raw.Members[i].Groups = []uint64{0, 1}
	}
	cfg, err := clusterbootstrap.BuildBootstrapPeerConfig(id.raw)
	require.NoError(t, err)
	dir := noderuntime.GroupDataDir(base, id.id, 0, true)
	require.NoError(t, os.MkdirAll(dir, 0700))
	intent := raftbootstrap.Intent{Identity: raftbootstrap.Identity{Cluster: cfg.Local.Cluster}, BaselineKind: raftbootstrap.Accepted,
		Minimum: raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1}, Floor: raftbootstrap.Floor{ActivationIndex: 2, Generation: 1},
		Baseline: raftbootstrap.Configuration{Index: 1}}
	var servers []raftengine.Server
	for i, member := range cfg.Provisions {
		n := member.Node
		intent.Baseline.Members = append(intent.Baseline.Members, raftbootstrap.Member{ID: n.Member, Address: n.Address, PublicKeyDigest: n.Key})
		intent.Baseline.State.Voters = append(intent.Baseline.State.Voters, n.Member)
		servers = append(servers, raftengine.Server{ID: fmt.Sprintf("n%d", i+1), Address: n.Address})
	}
	slices.Sort(intent.Baseline.State.Voters)
	digest, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	require.NoError(t, err)
	files := raftbootstrap.NewStore(dir)
	policy := raftbootstrap.Policy{Identity: intent.Identity, BaselineDigest: digest, Minimum: intent.Minimum, Floor: intent.Floor}
	require.NoError(t, files.Publish(intent, raftbootstrap.Evidence{Identity: &intent.Identity, BaselineDigest: &digest, RaftState: raftbootstrap.Intact, Policy: &policy}))
	st, err := store.NewPebbleStore(filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName))
	require.NoError(t, err)
	sm, err := kv.NewDurableTSOStateMachine(nil, requireRestartType[kv.TSODurableBacking](t, st))
	require.NoError(t, err)
	record, err := raftbootstrap.MarshalPolicyRecord(raftbootstrap.PolicyRecord{Version: 1, Identity: intent.Identity, BaselineDigest: digest, Minimum: intent.Minimum,
		ActivationIndex: 2, Generation: 1, LastConfigurationIndex: 1, Configuration: intent.Baseline})
	require.NoError(t, err)
	key, err := kv.BootstrapPolicyMetadataKey(intent.Identity)
	require.NoError(t, err)
	require.NoError(t, sm.ApplyConfigurationWithControl(t.Context(), 1, nil))
	require.Nil(t, sm.ApplyWithControl(t.Context(), 2, []byte("\x07TSOC\x01"), func(ctx context.Context, b store.RaftControlMetadataStore) error {
		return b.StageRaftControlMetadata(ctx, key, record)
	}))
	if mode == "lost-protocol" || mode == "pending-to-active" {
		require.Nil(t, sm.ApplyWithControl(t.Context(), 3, binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), 100), nil))
	}
	if mode == "lost-protocol" {
		require.Nil(t, sm.ApplyWithControl(t.Context(), 4, binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), 100), nil))
	}
	if mode == "ceiling" {
		require.Nil(t, sm.ApplyWithControl(t.Context(), 4, binary.BigEndian.AppendUint64([]byte{2}, 123), nil))
	}
	floor := uint64(100)
	if mode == "missing-watermark-receipt" {
		guard, err := kv.NewGuardedTSOStateMachine(sm, intent.Identity, nil)
		require.NoError(t, err)
		p, err := raftbootstrap.ParsePolicyRecord(record)
		require.NoError(t, err)
		witness, err := p.Witness()
		require.NoError(t, err)
		payload, err := kv.EncodeGuardedBootstrapCommand(raftbootstrap.GuardedCommand{Kind: raftbootstrap.ControlGuardedWatermark,
			Witness: witness, OperationID: raftbootstrap.OperationID{9}, Inner: kv.EncodeWatermarkAdvance(floor)})
		require.NoError(t, err)
		guard.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(4, 2, 0, payload))
		receipt := requireRestartType[raftbootstrap.GuardedReceipt](t, guard.Apply(payload))
		require.Equal(t, raftbootstrap.GuardedReceiptApplied, receipt.Verdict)
		guard.ClearApplyEntryIdentity()
	}
	if mode == "lost-protocol" {
		floor = 120
	}
	require.Nil(t, sm.ApplyWithControl(t.Context(), 5, binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), floor), nil))
	require.NoError(t, sm.SetDurableAppliedIndex(index))
	snapshot := &raftpb.Snapshot{Data: snapshotBody(t, sm), Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(2),
		ConfState: &raftpb.ConfState{Voters: intent.Baseline.State.Voters}}}
	require.NoError(t, st.Close())
	require.NoError(t, os.Mkdir(filepath.Join(dir, "snap"), 0700))
	require.NoError(t, snap.New(zap.NewNop(), filepath.Join(dir, "snap")).SaveSnap(snapshot))
	meta := append([]byte("EKVWID01"), intent.Identity.Cluster[:]...)
	meta = binary.BigEndian.AppendUint64(meta, 0)
	meta = binary.BigEndian.AppendUint64(meta, cfg.Local.Member)
	meta = append(meta, digest[:]...)
	sum := sha256.Sum256(meta)
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, "wal"), append(meta, sum[:]...))
	require.NoError(t, err)
	require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: snapshot.Metadata.Index, Term: snapshot.Metadata.Term, ConfState: snapshot.Metadata.ConfState}))
	require.NoError(t, w.Save(&raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index}, nil))
	require.NoError(t, w.Close())
	return tsoReceivePeer{base: base, id: id.id, servers: servers, allocation: floor, spec: &clusterbootstrap.GroupBootstrapSpec{Dir: dir, Files: files, Config: cfg, Intent: intent}}
}

func checkTSOReceiveWAL(t *testing.T, dir string, cut, commit uint64) {
	t.Helper()
	walDir := filepath.Join(dir, "wal")
	records, err := wal.ValidSnapshotEntries(zap.NewNop(), walDir)
	require.NoError(t, err)
	last := records[len(records)-1]
	require.Equal(t, cut, last.GetIndex())
	w, err := wal.Open(zap.NewNop(), walDir, last)
	require.NoError(t, err)
	_, hard, _, err := w.ReadAll()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.Equal(t, commit, hard.GetCommit())
}

func tsoPreflightCandidate(t *testing.T, source raftengine.StateMachine, id raftbootstrap.Identity, cut uint64, mode string, floor uint64) []byte {
	t.Helper()
	st := protectedTSOStore(t)
	b := requireRestartType[kv.TSODurableBacking](t, st)
	empty, err := kv.NewDurableTSOStateMachine(nil, b)
	require.NoError(t, err)
	require.NoError(t, empty.Restore(bytes.NewReader(snapshotBody(t, source))))
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, id)
	require.NoError(t, err)
	require.Nil(t, sm.ApplyWithControl(t.Context(), cut, nil, tsoCandidateMetadata(t, id, mode)))
	key := []byte("TSO/scalars/v1")
	require.NoError(t, b.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
		raw, err := b.ReadRaftControlMetadata(ctx, key)
		if err != nil {
			return err
		}
		switch mode {
		case "lost-protocol":
			binary.BigEndian.PutUint64(raw[26:], 0)
		case "first-activation":
			raw[17] = 1
			binary.BigEndian.PutUint64(raw[18:], floor-1)
			binary.BigEndian.PutUint64(raw[8:], floor+10)
		case "pending-to-active":
			raw[17] = 1
			binary.BigEndian.PutUint64(raw[18:], floor)
		case "ceiling":
			binary.BigEndian.PutUint64(raw, 0)
		case "configuration":
			binary.BigEndian.PutUint64(raw[len(raw)-8:], sm.AppliedConfigurationIndex()-1)
		case "prepared-watermark":
			binary.BigEndian.PutUint64(raw[8:], floor+1)
		case "prepared-ceiling":
			binary.BigEndian.PutUint64(raw, binary.BigEndian.Uint64(raw)+1)
		}
		return b.StageRaftControlMetadata(ctx, key, raw)
	}))
	return snapshotBody(t, sm)
}

func tsoCandidateMetadata(t *testing.T, id raftbootstrap.Identity, mode string) kv.TSOControlStage {
	t.Helper()
	return func(ctx context.Context, metadata store.RaftControlMetadataStore) error {
		switch mode {
		case "wrong-baseline":
			key, err := kv.BootstrapPolicyMetadataKey(id)
			require.NoError(t, err)
			raw, err := metadata.ReadRaftControlMetadata(ctx, key)
			require.NoError(t, err)
			p, err := raftbootstrap.ParsePolicyRecord(raw)
			require.NoError(t, err)
			p.BaselineDigest[0] ^= 1
			raw, err = raftbootstrap.MarshalPolicyRecord(p)
			require.NoError(t, err)
			return metadata.StageRaftControlMetadata(ctx, key, raw)
		case "missing-watermark-receipt":
			key := append([]byte(store.RaftControlReceiptKeyPrefix), id.Cluster[:]...)
			key = binary.BigEndian.AppendUint64(key, id.Group)
			return metadata.DeleteRaftControlMetadata(ctx, binary.BigEndian.AppendUint64(key, 4))
		default:
			return nil
		}
	}
}

func TestTSOPreparedConfigurationBeforeSwap(t *testing.T) {
	for _, mode := range []string{"configuration", "prepared-watermark", "prepared-ceiling"} {
		t.Run(mode, func(t *testing.T) { checkPreparedTSOBeforeSwap(t, mode) })
	}
}

func checkPreparedTSOBeforeSwap(t *testing.T, mode string) {
	t.Helper()
	spec, _, st, _ := preparedTSOFixture(t, 7)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, spec.Intent.Identity)
	require.NoError(t, err)
	image := tsoPreflightCandidate(t, sm, spec.Intent.Identity, 10, mode, 42)
	rows := requireRestartType[kv.BootstrapMetadataReader](t, st)
	r := bytes.NewReader(image)
	require.NoError(t, kv.ReadTSOControlSnapshotHeader(r))
	err = kv.InspectBootstrapSnapshotMetadata(spec.Dir, r, nil, func(applied uint64, candidate kv.BootstrapMetadataReader) error {
		return kv.ValidateReceivedTSOControl(t.Context(), spec.Intent.Identity, 10, applied, candidate, rows)
	})
	require.ErrorIs(t, err, kv.ErrTSODurableBacking)
	before, err := store.ProbeBootstrapBaseline(t.Context(), st)
	require.NoError(t, err)
	require.ErrorIs(t, sm.RestoreAt(10, bytes.NewReader(image)), kv.ErrTSODurableBacking)
	after, err := store.ProbeBootstrapBaseline(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func dispatchTSOReceive(t *testing.T, a, b *clusterbootstrap.GroupRuntime, listener net.Listener, image []byte, cut uint64) {
	t.Helper()
	cfg := a.BootstrapPeerConfig
	remote := b.BootstrapPeerConfig.Local
	server := grpc.NewServer(b.TransportServerOptions...)
	clusterbootstrap.RuntimeCore(b).RegisterGRPC(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	transport := etcd.NewGRPCTransport([]etcd.Peer{{ID: "n2", NodeID: remote.Member, Address: remote.Address}})
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	require.NoError(t, transport.ConfigurePeerSessions(a.BootstrapDomain.Owners[0], 0, cfg.ClientTLS, map[uint64]peersession.Node{remote.Member: remote}))
	var voters []uint64
	for _, p := range cfg.Provisions {
		voters = append(voters, p.Node.Member)
	}
	slices.Sort(voters)
	term := b.Engine.Status().Term + 1
	err := transport.Dispatch(t.Context(), raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(cfg.Local.Member), To: proto.Uint64(remote.Member),
		Term: proto.Uint64(term), Snapshot: &raftpb.Snapshot{Data: image, Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(cut), Term: proto.Uint64(term),
			ConfState: &raftpb.ConfState{Voters: voters}}}})
	require.NoError(t, err)
}

func TestReceivedRestartDedicatedTSO(t *testing.T) {
	for _, tc := range []tsoRestartCase{
		{mode: "prepared"},
		{mode: "activated", activate: true, launch: true},
		{mode: "activated-reopen", activate: true},
		{mode: "configuration-floor", failure: &restartFailure{wantMessage: "configuration index regressed"}},
		{mode: "wrong-artifact", failure: &restartFailure{wantErr: raftbootstrap.ErrInconsistent}},
		{mode: "prepared-no-artifact", launch: true},
		{mode: "prepared-no-artifact-reopen"},
		{mode: "missing-receipt", activate: true, corruptReceipt: true, failure: &restartFailure{wantMessage: "activation receipt"}},
		{mode: "missing-policy", activate: true, failure: &restartFailure{wantErr: raftbootstrap.ErrInconsistent}},
		{mode: "receipt-only", activate: true, failure: &restartFailure{wantMessage: "activation receipt without policy"}},
		{mode: "generation", activate: true, failure: &restartFailure{wantErr: raftbootstrap.ErrInconsistent}},
		{mode: "rejected-receipt", activate: true, corruptReceipt: true, failure: &restartFailure{wantErr: raftbootstrap.ErrInconsistent, wantMessage: "activation receipt differs"}},
		{mode: "scalar-ahead", failure: &restartFailure{wantErr: kv.ErrTSODurableBacking}},
		{mode: "stale-image", failure: &restartFailure{wantErr: kv.ErrTSODurableBacking}},
		{mode: "incomplete-control-format", failure: &restartFailure{wantMessage: "snapshot format lacks complete Raft control metadata"}},
	} {
		t.Run(tc.mode, func(t *testing.T) { checkDedicatedTSORestart(t, tc) })
	}
}

func checkDedicatedTSORestart(t *testing.T, tc tsoRestartCase) {
	t.Helper()
	mode := tc.mode
	smallRestartWAL(t)
	base, profile, manifest, configs := prepareTSOEnablementProfile(t)
	dir := noderuntime.GroupDataDir(base, "n1", 0, true)
	restoreFloor := preparedRestartFloor(t, dir, mode)
	active := tc.activatedPolicy(t, base, configs, profile, manifest)
	restoreFloor()
	// The migration helper built both groups in explicit group-N
	// directories. Run uses the legacy single-data-group layout.
	target := t.TempDir()
	dataDir := noderuntime.GroupDataDir(target, "n1", 1, false)
	require.NoError(t, os.Rename(noderuntime.GroupDataDir(base, "n1", 1, true), dataDir))
	tsoDir := noderuntime.GroupDataDir(target, "n1", 0, false)
	require.NoError(t, os.Rename(dir, tsoDir))
	base, dir = target, tsoDir
	path := filepath.Join(dir, clusterbootstrap.DedicatedTSOControlStoreName)
	if tc.corruptReceipt {
		corruptTSORestartReceipt(t, path, manifest.Identity, active.ActivationIndex, mode)
	}
	prepared, index := writeTSORestartCut(t, dir, path, mode, manifest)
	configPath := filepath.Join(configs, "group-0.json")
	switch mode {
	case "prepared-no-artifact", "prepared-no-artifact-reopen":
		setRestartActivation(t, configPath, "")
	case "wrong-artifact":
		setRestartActivation(t, configPath, filepath.Join(configs, "activation-1.bin"))
	}
	record, err := os.ReadFile(filepath.Join(dir, restartPending))
	require.NoError(t, err)
	args := []string{"--raftId", "n1", "--raftDataDir", base, "--address", profile[1].Address, "--raftGroups", fmt.Sprintf("0=%s,1=%s", profile[0].Address, profile[1].Address), "--shardRanges", ":=1", "--raftBootstrapPeerConfigDir", configs, "--healthAddress", "127.0.0.1:0"}
	if tc.launch {
		launchThroughReceivedCompletion(t, dir, index, args)
	}
	for attempt := range 2 {
		var runtimes []*clusterbootstrap.GroupRuntime
		if attempt == 1 && tc.failure != nil {
			fs := flag.NewFlagSet("received-tso", flag.ContinueOnError)
			flags := RegisterFlags(fs)
			require.NoError(t, fs.Parse(args))
			err = Run(flags)
		} else {
			runtimes, _, err = buildShardGroups(nil, "n1", base, profile, true, false, noderuntime.BootstrapConfig{PeerConfigDir: configs},
				enablementFactory(), nil, kv.NewHLC(), kv.NewActiveTimestampTracker(), nil, nil, "", encryptionwiring.WriteWiring{}, distribution.NewEngine())
		}
		if tc.failure != nil {
			tc.checkFailure(t, err, runtimes, dir, path, record, manifest.Watermark)
			continue
		}
		require.NoError(t, err)
		checkRecoveredTSORuntime(t, runtimes, dir, index, manifest, prepared, tc.activate, active)
	}
	checkOrdinaryTSOReceiptRecovery(t, mode, base, configs, dir, path, profile, manifest, prepared)
}

func (tc tsoRestartCase) activatedPolicy(t *testing.T, base, configs string, profile []noderuntime.GroupSpec, manifest raftbootstrap.BaselineManifest) raftbootstrap.PolicyRecord {
	t.Helper()
	var active raftbootstrap.PolicyRecord
	if tc.activate {
		node := tsoEnablementStart(t, base, configs, profile)
		if tc.mode != "receipt-only" {
			tsoEnablementAllocate(t, node, manifest.Watermark, false)
		}
		active = tsoEnablementCapture(t, node).policies[0]
		meta := requireRestartType[store.RaftControlMetadataStore](t, node.runtimes[0].Store)
		require.Eventually(t, func() bool { _, err := kv.ReadSlotPublication(t.Context(), meta, manifest.Identity); return err == nil }, enablementE2EWait, bootstrapE2EWaitInterval)
		node.close()
	}
	return active
}

func checkOrdinaryTSOReceiptRecovery(t *testing.T, mode, base, configs, dir, path string, profile []noderuntime.GroupSpec, manifest raftbootstrap.BaselineManifest, prepared kv.PreparedBootstrapActivation) {
	t.Helper()
	if mode != "receipt-only" {
		return
	}
	// The interrupted fixture deliberately removes the local preparation.
	// Restore its genuine signed row for an ordinary floor-zero open.
	st, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	meta := requireRestartType[store.RaftControlMetadataStore](t, st)
	require.NoError(t, kv.StagePreparedBootstrapActivation(t.Context(), meta, manifest.Identity, prepared))
	require.NoError(t, st.Close())
	checkOrdinaryReceiptRecovery(t, dir, func() ([]*clusterbootstrap.GroupRuntime, error) {
		tracker := kv.NewActiveTimestampTracker()
		defer tracker.Close()
		nodes, _, err := buildShardGroups(nil, "n1", base, profile, true, false, noderuntime.BootstrapConfig{PeerConfigDir: configs},
			enablementFactory(), nil, kv.NewHLC(), tracker, nil, nil, "", encryptionwiring.WriteWiring{}, distribution.NewEngine())
		return nodes, err
	})
}

func checkOrdinaryReceiptRecovery(t *testing.T, dir string, open func() ([]*clusterbootstrap.GroupRuntime, error)) {
	t.Helper()
	// Keep the selected snapshot and its WAL. An ordinary open has no pending record.
	require.NoError(t, os.Remove(filepath.Join(dir, restartPending)))
	for range 2 {
		nodes, err := open()
		closeRaftGroupRuntimes(nodes)
		require.Empty(t, nodes)
		require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
		require.ErrorContains(t, err, "activation receipt without policy")
	}
}

func corruptTSORestartReceipt(t *testing.T, path string, identity raftbootstrap.Identity, activationIndex uint64, mode string) {
	t.Helper()
	slot := append([]byte(store.RaftControlReceiptKeyPrefix), identity.Cluster[:]...)
	slot = binary.BigEndian.AppendUint64(slot, identity.Group)
	slot = binary.BigEndian.AppendUint64(slot, activationIndex)
	backing, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	raw, err := requireRestartType[store.RaftControlMetadataStore](t, backing).ReadRaftControlMetadata(t.Context(), slot)
	require.NoError(t, err)
	require.NoError(t, backing.Close())
	receipt, err := raftbootstrap.ParseActivationReceipt(raw)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.ActivationReceiptApplied, receipt.Verdict)
	db, err := pebble.Open(path, nil)
	require.NoError(t, err)
	physical := append([]byte(store.RaftControlMetadataPrefix), slot...)
	value, c, err := db.Get(physical)
	require.NoError(t, err)
	prefix, present := bytes.CutSuffix(value, raw)
	require.True(t, present, "fixture receipt must be plaintext")
	header := bytes.Clone(prefix)
	require.NoError(t, c.Close())
	if mode == "missing-receipt" {
		require.NoError(t, db.Delete(physical, pebble.Sync))
	} else {
		receipt.Verdict = raftbootstrap.ActivationReceiptRejectedStale
		receipt.PolicyDigest = raftbootstrap.Digest{}
		encoded, err := raftbootstrap.EncodeActivationReceipt(receipt)
		require.NoError(t, err)
		require.NoError(t, db.Set(physical, append(header, encoded...), pebble.Sync))
	}
	require.NoError(t, db.Close())
}

func writeTSORestartCut(t *testing.T, dir, path, mode string, manifest raftbootstrap.BaselineManifest) (kv.PreparedBootstrapActivation, uint64) {
	t.Helper()
	st, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	sm, err := clusterbootstrap.NewProtectedTSOStateMachine(st, nil, manifest.Identity)
	require.NoError(t, err)
	previous, known, err := requireRestartType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	index := previous + 10
	floor := sm.AppliedConfigurationIndex()
	if mode == "configuration-floor" {
		floor++
	}
	require.NoError(t, sm.SetDurableAppliedIndex(index))
	if mode == "scalar-ahead" {
		// The scalar row claims a later index than its backing marker.
		// Keep the marker at the selected cut to exercise the row check.
		meta := requireRestartType[store.RaftControlMetadataStore](t, st)
		key := []byte("TSO/scalars/v1")
		require.NoError(t, meta.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			raw, err := meta.ReadRaftControlMetadata(ctx, key)
			if err != nil {
				return err
			}
			binary.BigEndian.PutUint64(raw[len(raw)-16:], index+1)
			return meta.StageRaftControlMetadata(ctx, key, raw)
		}))
	}
	if mode == "missing-policy" || mode == "receipt-only" || mode == "generation" {
		changeRestartPolicy(t, st, manifest.Identity, mode)
	}
	image := snapshotBody(t, sm)
	if mode == "stale-image" {
		index += 2
		require.Nil(t, sm.ApplyWithControl(t.Context(), index-1, binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), manifest.Watermark+1), nil))
	}
	if mode == "incomplete-control-format" {
		require.Equal(t, "EKVTSO06", string(image[:8]))
		copy(image[8:16], "obsolete")
	}
	meta := requireRestartType[store.RaftControlMetadataStore](t, st)
	prepared, err := kv.ReadPreparedBootstrapActivation(t.Context(), meta, manifest.Identity)
	require.NoError(t, err)
	removeRestartPreparation(t, meta, prepared)
	require.NoError(t, st.Close())
	writeInterruptedCut(t, dir, 0, index, floor, image, false)
	require.NoError(t, os.Rename(path, path+"-restore-backup-interrupted"))
	return prepared, index
}

func (tc tsoRestartCase) checkFailure(t *testing.T, err error, runtimes []*clusterbootstrap.GroupRuntime, dir, path string, record []byte, watermark uint64) {
	t.Helper()
	if len(runtimes) > 0 {
		defer closeRaftGroupRuntimes(runtimes)
		defer runtimes[0].BootstrapDomain.Admission.Close()
	}
	tc.failure.check(t, err)
	if tc.mode == "stale-image" {
		reopened, err := store.NewPebbleStore(path)
		require.NoError(t, err)
		state, err := kv.NewDurableTSOStateMachine(nil, requireRestartType[kv.TSODurableBacking](t, reopened))
		require.NoError(t, err)
		require.Equal(t, watermark+1, state.AllocationFloor())
		require.NoError(t, reopened.Close())
	}
	require.Nil(t, runtimes)
	current, err := os.ReadFile(filepath.Join(dir, restartPending))
	require.NoError(t, err)
	require.Equal(t, record, current)
}

func checkRecoveredTSORuntime(t *testing.T, runtimes []*clusterbootstrap.GroupRuntime, dir string, index uint64, manifest raftbootstrap.BaselineManifest, prepared kv.PreparedBootstrapActivation, activated bool, active raftbootstrap.PolicyRecord) {
	t.Helper()
	defer closeRaftGroupRuntimes(runtimes)
	defer runtimes[0].BootstrapDomain.Admission.Close()
	require.NoFileExists(t, filepath.Join(dir, restartPending))
	rt := runtimes[0]
	require.GreaterOrEqual(t, rt.Engine.Status().AppliedIndex, index)
	require.Equal(t, manifest.Configuration.Index, rt.Engine.Status().ConfigurationIndex)
	actual, err := kv.ReadPreparedBootstrapActivation(t.Context(), requireRestartType[store.RaftControlMetadataStore](t, rt.Store), manifest.Identity)
	require.NoError(t, err)
	require.Equal(t, prepared, actual)
	require.False(t, rt.PublicReady())
	if activated {
		policy, err := kv.LoadAppliedBootstrapPolicy(t.Context(), rt.Store, manifest.Identity, rt.Engine.Status().AppliedIndex)
		require.NoError(t, err)
		require.Equal(t, active, policy)
		require.Equal(t, peersession.ControlReady, rt.BootstrapDomain.Admission.Stage(0))
	} else {
		require.Equal(t, peersession.IdentityReady, rt.BootstrapDomain.Admission.Stage(0))
	}
}

func preparedRestartFloor(t *testing.T, dir, mode string) func() {
	t.Helper()
	if mode != "receipt-only" {
		return func() {}
	}
	intent, present, err := raftbootstrap.NewStore(dir).LoadIntent()
	require.NoError(t, err)
	require.True(t, present)
	require.Zero(t, intent.Floor)
	path := filepath.Join(dir, raftbootstrap.IntentFile)
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return func() { require.NoError(t, os.WriteFile(path, b, 0600)) }
}

func TestPortableCandidatePreflight(t *testing.T) {
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	for _, mode := range []string{"missing-policy", "receipt-only", "generation", "stale", "term", "valid"} {
		t.Run(mode, func(t *testing.T) {
			f := newBootstrapRotationE2EFixture(t, true)
			restoreFloor := preparedRestartFloor(t, f.dir, mode)
			n := f.protected(t)
			meta := requireRestartType[store.RaftControlMetadataStore](t, n.runtime.Store)
			var cmd raftbootstrap.ActivationCommand
			require.Eventually(t, func() bool {
				var err error
				cmd, err = kv.ReadSlotPublication(t.Context(), meta, f.manifest.Identity)
				return err == nil
			}, enablementE2EWait, bootstrapE2EWaitInterval)
			index := n.runtime.Engine.Status().AppliedIndex + 10
			current := snapshotBody(t, n.runtime.StateMachine)
			n.close()
			restoreFloor()
			image := encryptedRestartImage(t, f, mode, index)
			if mode == "receipt-only" {
				image = useCurrentSnapshotHeader(t, image, current)
			}
			if mode == "stale" {
				index++
			}
			term := cmd.Proof.Receipt.Entry.Term
			if mode == "term" {
				term--
			}
			writeInterruptedCutTerm(t, f.dir, 1, index, f.manifest.Configuration.Index, image, false, term)
			sc, err := encryption.ReadSidecar(f.sidecarPath)
			require.NoError(t, err)
			keys := encryption.NewKeystore()
			require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, f.wrapper, sc))
			cipher, err := encryption.NewCipher(keys)
			require.NoError(t, err)
			for range 2 {
				opens, err := prepareReceivedGroups("n1", f.base, []noderuntime.GroupSpec{f.group}, false, false, noderuntime.BootstrapConfig{PeerConfigDir: f.configDir})
				require.NoError(t, err)
				st, err := opens[1].Store.Open(store.WithRecoveryDecryption(cipher))
				require.NoError(t, err)
				// The builder attaches the sidecar-pinned envelope runtime before preflight.
				opens[1].Spec.Domain = n.domain
				err = opens[1].ValidatePendingActivation(st, cipher)
				require.NoError(t, st.Close())
				require.NoError(t, opens.close())
				if mode == "receipt-only" {
					require.ErrorContains(t, err, "activation receipt without policy")
				}
				if mode == "valid" {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
				}
				require.FileExists(t, filepath.Join(f.dir, restartPending))
			}
			if mode == "receipt-only" {
				checkOrdinaryReceiptRecovery(t, f.dir, func() ([]*clusterbootstrap.GroupRuntime, error) { return restartEncrypted(t, f, false) })
			}
		})
	}
}

// The ordinary registry guard checks the encryption checkpoint before admission.
// Preserve the live owner's header when the body represents its current DB.
func useCurrentSnapshotHeader(t *testing.T, candidate, current []byte) []byte {
	t.Helper()
	headerLen := func(image []byte) int {
		t.Helper()
		require.Equal(t, "EKVTHLC2", string(image[:8]))
		return 10 + int(binary.BigEndian.Uint16(image[8:10]))
	}
	return append(bytes.Clone(current[:headerLen(current)]), candidate[headerLen(candidate):]...)
}

func changeRestartPolicy(t *testing.T, st store.MVCCStore, id raftbootstrap.Identity, mode string) {
	t.Helper()
	meta := requireRestartType[store.RaftControlMetadataStore](t, st)
	key, err := kv.BootstrapPolicyMetadataKey(id)
	require.NoError(t, err)
	require.NoError(t, meta.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
		if mode == "receipt-only" {
			published, err := kv.ReadSlotPublication(ctx, meta, id)
			if err != nil {
				return err
			}
			k, err := raftbootstrap.ReceiptKey(published.Proof.Receipt.Entry)
			require.NoError(t, err)
			receipt, err := meta.ReadRaftControlMetadata(ctx, k)
			require.NoError(t, err)
			applied, err := raftbootstrap.ParseActivationReceipt(receipt)
			require.NoError(t, err)
			require.Equal(t, published.Proof.Receipt, applied)
			require.Equal(t, raftbootstrap.ActivationReceiptApplied, applied.Verdict)
			for _, prefix := range []string{"B/activation/", "B/activation-slot/"} {
				k := append([]byte(prefix), id.Cluster[:]...)
				if err := meta.DeleteRaftControlMetadata(ctx, binary.BigEndian.AppendUint64(k, id.Group)); err != nil {
					return err
				}
			}
		}
		if mode == "missing-policy" || mode == "receipt-only" {
			return meta.DeleteRaftControlMetadata(ctx, key)
		}
		raw, err := meta.ReadRaftControlMetadata(ctx, key)
		if err != nil {
			return err
		}
		p, err := raftbootstrap.ParsePolicyRecord(raw)
		if err != nil {
			return err
		}
		p.Generation++
		raw, err = raftbootstrap.MarshalPolicyRecord(p)
		if err != nil {
			return err
		}
		return meta.StageRaftControlMetadata(ctx, key, raw)
	}))
}

func TestPortableInspectionCrashPreservesSelection(t *testing.T) {
	const groupEnv = "ELASTICKV_TEST_INSPECTION_GROUP"
	if group := os.Getenv(groupEnv); group != "" {
		body, err := os.Open(os.Getenv("ELASTICKV_TEST_INSPECTION_SST"))
		require.NoError(t, err)
		err = kv.InspectBootstrapSnapshotBody(group, body, nil, func(marker uint64, _ func([]byte) ([]byte, error)) error {
			require.EqualValues(t, 12, marker)
			os.Exit(41)
			return nil
		})
		t.Fatalf("expected crash after SST ingest, got %v", err)
	}
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	n := f.protected(t)
	n.close()
	selection := func() (etcd.SnapshotCut, [32]byte, []byte) {
		opens, err := prepareReceivedGroups("n1", f.base, []noderuntime.GroupSpec{f.group}, false, false, noderuntime.BootstrapConfig{PeerConfigDir: f.configDir})
		require.NoError(t, err)
		defer func() { require.NoError(t, opens.close()) }()
		native := opens[1].Native
		r, present, err := native.Payload()
		require.NoError(t, err)
		require.True(t, present)
		image, err := io.ReadAll(r)
		require.NoError(t, err)
		intent, err := os.ReadFile(filepath.Join(f.dir, raftbootstrap.IntentFile))
		require.NoError(t, err)
		require.NotZero(t, opens[1].Spec.Intent.Floor.ActivationIndex)
		return native.SnapshotCut(), sha256.Sum256(image), intent
	}
	cut, digest, floor := selection()
	src, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "source"), store.WithSSTIngestSnapshots(true))
	require.NoError(t, err)
	require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, src).SetDurableAppliedIndex(12))
	snap, err := src.Snapshot()
	require.NoError(t, err)
	var sst bytes.Buffer
	_, err = snap.WriteTo(&sst)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, src.Close())
	path := filepath.Join(t.TempDir(), "inspection.sst")
	require.NoError(t, os.WriteFile(path, sst.Bytes(), 0600))
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPortableInspectionCrashPreservesSelection$")
	cmd.Env = append(os.Environ(), groupEnv+"="+f.dir, "ELASTICKV_TEST_INSPECTION_SST="+path)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, 41, exit.ExitCode(), "%s", output)
	work := filepath.Join(f.dir, ".activation-checkpoint-*")
	dead, err := filepath.Glob(work)
	require.NoError(t, err)
	require.Len(t, dead, 1)
	// Keep another real ingested database leased while group open reclaims
	// the child process's database. Both selections must recover the same cut.
	err = kv.InspectBootstrapSnapshotBody(f.dir, bytes.NewReader(sst.Bytes()), nil, func(_ uint64, _ func([]byte) ([]byte, error)) error {
		for range 2 {
			actual, body, intent := selection()
			require.Equal(t, cut, actual)
			require.Equal(t, digest, body)
			require.Equal(t, floor, intent)
			require.NoDirExists(t, dead[0])
			live, err := filepath.Glob(work)
			require.NoError(t, err)
			require.Len(t, live, 1)
			require.DirExists(t, filepath.Join(live[0], "fsm.db"))
		}
		return nil
	})
	require.NoError(t, err)
}
