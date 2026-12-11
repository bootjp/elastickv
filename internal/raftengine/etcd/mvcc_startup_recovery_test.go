package etcd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

var testMVCCReceiptKey = [32]byte{3}

func testMVCCActivationAuthorizer() kv.FSMOption {
	return kv.WithMVCCActivationAuthorizer(func(_ context.Context, command kv.MVCCActivationCommand) error {
		if string(command.Authorization) != "test-all-members-and-drained-jobs" {
			return kv.ErrMVCCActivationUnauthorized
		}
		return nil
	})
}

func seedMVCCStartupReceipt(t *testing.T, dir string) (store.MVCCActivation, mvccWALRecoveryReceipt) {
	t.Helper()
	fsmDir := filepath.Join(dir, "fsm.db")
	st, err := store.NewPebbleStore(fsmDir)
	require.NoError(t, err)
	cfg := OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001", DataDir: dir,
		Bootstrap: true, StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer())}
	active, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	writeSnapshotCrashValue(t, active, "before", 1)

	command := kv.MVCCActivationCommand{
		Lineage: [16]byte{1}, Configuration: raftengine.NativeConfiguration{
			Index: 1, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: cfg.LocalAddress}},
		},
		Authorization: []byte("test-all-members-and-drained-jobs"),
	}
	payload, err := kv.MarshalMVCCActivationCommand(command)
	require.NoError(t, err)
	result, err := active.Propose(t.Context(), payload)
	require.NoError(t, err)
	activation, ok := result.Response.(store.MVCCActivation)
	require.True(t, ok, "activation response: %v", result.Response)
	require.Greater(t, activation.Index, uint64(1))
	require.NoError(t, active.Close())
	require.NoError(t, st.Close())

	binding := mvccWALRecoveryBinding{Replica: cfg.NodeID, Lineage: activation.Lineage, Generation: [16]byte{2}}
	key := testMVCCReceiptKey
	durable, entries, err := readMVCCWALRecoveryBoundary(t.Context(), dir)
	require.NoError(t, err)
	entry, err := testMVCCActivationEntry(activation, durable, entries)
	require.NoError(t, err)
	receipt := mvccWALRecoveryReceipt{KeyID: "test-key", Binding: binding, Activation: entry, Boundary: durable}
	receipt.Tag, err = receipt.tag(key)
	require.NoError(t, err)

	return activation, receipt
}

func testMVCCStartupConfig(dir string, fsm raftengine.StateMachine, transport *GRPCTransport) OpenConfig {
	return OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001", DataDir: dir,
		StateMachine: fsm, Transport: transport}
}

func TestMVCCStartupRejectsFSMAheadOfAuthenticatedCommit(t *testing.T) {
	for _, mode := range []string{"sync certificate", "async journal"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			activation, receipt := seedMVCCStartupReceipt(t, dir)
			st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), kv.WithAuthenticatedMVCCStartup(
				func(ctx context.Context, marker store.MVCCActivation, recovered uint64) ([32]byte, error) {
					return verifyMVCCStartupFixture(ctx, dir, activation, marker, recovered, receipt)
				}))
			writer := testutil.RequireType[raftengine.AppliedIndexWriter](t, fsm)
			ahead := receipt.Boundary.Commit + 1
			require.NoError(t, writer.SetDurableAppliedIndex(ahead))
			transport := NewGRPCTransport(nil)
			t.Cleanup(func() { require.NoError(t, transport.Close()) })
			cfg := testMVCCStartupConfig(dir, fsm, transport)
			attachTestMVCCCertificate(t, &cfg, receipt)
			if mode == "async journal" {
				journal := &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
				require.NoError(t, journal.initialize(t.Context()))
				cfg.mvccStartupCertificate, cfg.mvccWALJournal, cfg.asyncMVCCStorage = nil, journal, true
			}
			e, err := Open(t.Context(), cfg)
			if e != nil {
				require.NoError(t, e.Close())
			}
			require.ErrorContains(t, err, "FSM applied index is ahead of the authenticated WAL commit")
			assertStartupIngressClosed(t, transport)
			have, _, err := testutil.RequireType[raftengine.AppliedIndexReader](t, fsm).LastAppliedIndex()
			require.NoError(t, err)
			require.Equal(t, ahead, have, "canonical FSM must survive rejected recovery")
		})
	}
}

func TestMVCCNativeStartupMigrationBeforeIngress(t *testing.T) {
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	binding, entry, durable := receipt.Binding, receipt.Activation, receipt.Boundary
	key := testMVCCReceiptKey

	changed := receipt
	changed.Boundary.Vote++
	require.ErrorContains(t, changed.verify("test-key", key, binding, entry, changed.Boundary), "authentication failed")
	different := binding
	different.Generation[0]++
	require.ErrorContains(t, receipt.verify("test-key", key, different, entry, durable), "does not match")

	fsmDir := filepath.Join(dir, "fsm.db")
	st, err := store.OpenRecoveredRaftPebbleStore(fsmDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	entered, resume := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	})
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, marker store.MVCCActivation, recovered uint64) ([32]byte, error) {
		close(entered)
		<-resume
		return verifyMVCCStartupFixture(t.Context(), dir, activation, marker, recovered, receipt)
	})
	transport := NewGRPCTransport(nil)
	defer func() { require.NoError(t, transport.Close()) }()
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verify), transport)
	attachTestMVCCCertificate(t, &cfg, receipt)
	bad := cfg
	cert := *cfg.mvccStartupCertificate
	cert.receipt.Boundary.Tail[0] ^= 1
	bad.mvccStartupCertificate = &cert
	_, err = Open(t.Context(), bad)
	require.ErrorContains(t, err, "authenticate MVCC WAL before replay")
	assertStartupIngressClosed(t, transport)
	require.NoFileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))

	journal := &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
	require.NoError(t, journal.initialize(t.Context()))
	cfg.mvccStartupCertificate, cfg.mvccWALJournal = nil, journal
	done := make(chan openResult, 1)
	go func() {
		e, err := Open(t.Context(), cfg)
		done <- openResult{engine: e, err: err}
	}()
	select {
	case <-entered:
	case result := <-done:
		t.Fatalf("startup returned before verification: %v", result.err)
	case <-time.After(10 * time.Second):
		t.Fatal("startup did not reach verification")
	}
	assertStartupIngressClosed(t, transport)
	close(resume)
	opened := requireOpenResult(t, done, 10*time.Second, "restart did not complete migration")
	require.NoError(t, opened.err)
	defer func() { require.NoError(t, opened.engine.Close()) }()
	_, err = transport.Send(t.Context(), nil)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
	writeSnapshotCrashValue(t, opened.engine, "after", 2)
	value, err := st.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	require.Equal(t, []byte("after"), value)
}

func attachTestMVCCCertificate(t *testing.T, cfg *OpenConfig, receipt mvccWALRecoveryReceipt) {
	t.Helper()
	owner, err := AcquireRaftDirectoryOwnership(cfg.DataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cfg.directoryOwnership = owner
	cfg.mvccStartupCertificate = &mvccStartupCertificate{keyID: "test-key", key: testMVCCReceiptKey, binding: receipt.Binding, receipt: receipt}
}

func verifyMVCCStartupFixture(ctx context.Context, dir string, activation, marker store.MVCCActivation, recovered uint64, receipt mvccWALRecoveryReceipt) ([32]byte, error) {
	observed, entries, err := readMVCCWALRecoveryBoundary(ctx, dir)
	if err != nil {
		return [32]byte{}, err
	}
	if marker != activation || observed.Commit != recovered {
		return [32]byte{}, errors.New("wrong recovered test cut")
	}
	entry, err := testMVCCActivationEntry(marker, observed, entries)
	if err != nil {
		return [32]byte{}, err
	}
	if err := receipt.verify("test-key", testMVCCReceiptKey, receipt.Binding, entry, observed); err != nil {
		return [32]byte{}, err
	}
	return receipt.Tag, nil
}

func testMVCCActivationEntry(marker store.MVCCActivation, boundary mvccWALRecoveryBoundary, entries []*raftpb.Entry) (raftengine.AppliedEntryIdentity, error) {
	if marker.Index <= boundary.SnapshotIndex || marker.Index > boundary.Commit || marker.Index > boundary.Last {
		return raftengine.AppliedEntryIdentity{}, errors.New("activation not in retained committed entries")
	}
	entry := entries[marker.Index-boundary.SnapshotIndex-1]
	_, payload, ok := decodeProposalEnvelope(entry.GetData())
	if !ok {
		return raftengine.AppliedEntryIdentity{}, errors.New("missing committed proposal payload")
	}
	identity := raftengine.NewAppliedEntryIdentity(marker.Index, entry.GetTerm(), int32(entry.GetType()), payload)
	if marker.EntryDigest != identity.Digest || marker.Term != identity.Term {
		return raftengine.AppliedEntryIdentity{}, errors.New("wrong activation digest or term")
	}
	return identity, nil
}

type mvccStartupFixture struct {
	Activation store.MVCCActivation
	Receipt    mvccWALRecoveryReceipt
}

type mvccStartupPowerStore interface {
	store.MVCCStore
	store.MVCCStartupMigrator
	store.MVCCActivationStore
	store.RaftControlMetadataStore
	raftengine.AppliedIndexWriter
	raftengine.AppliedIndexReader
	raftengine.StartupSyncer
}

type mvccCutAfterSwap struct{ mvccStartupPowerStore }

func (s mvccCutAfterSwap) CompleteMVCCStartupMigration(ctx context.Context, cut store.MVCCStartupCut) error {
	if err := s.mvccStartupPowerStore.CompleteMVCCStartupMigration(ctx, cut); err != nil {
		return err
	}
	stopSnapshotCrashProcess()
	return nil
}

func TestMVCCStartupMigrationPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT")
	if mode == "" {
		t.Skip("requires a disposable VM")
	}
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	require.NotEmpty(t, dir)
	phase := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE")
	require.Contains(t, []string{"before-mvcc-swap", "after-mvcc-swap"}, phase)
	fixtureFile := filepath.Join(dir, "mvcc-power-test-receipt.json")
	if mode == "cut" {
		require.NoError(t, os.MkdirAll(dir, 0o700))
		activation, receipt := seedMVCCStartupReceipt(t, dir)
		body, err := json.Marshal(mvccStartupFixture{Activation: activation, Receipt: receipt})
		require.NoError(t, err)
		require.NoError(t, writeAndSyncFile(fixtureFile, body))
	}
	raw, err := os.ReadFile(fixtureFile)
	require.NoError(t, err)
	var fixture mvccStartupFixture
	require.NoError(t, json.Unmarshal(raw, &fixture))
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	if mode == "cut" && phase == "after-mvcc-swap" {
		durable, ok := st.(mvccStartupPowerStore)
		require.True(t, ok)
		st = mvccCutAfterSwap{durable}
	}
	var journal *mvccWALJournal
	verify := kv.WithAuthenticatedMVCCStartup(func(ctx context.Context, marker store.MVCCActivation, recovered uint64) ([32]byte, error) {
		digest, err := verifyMVCCStartupFixture(ctx, dir, fixture.Activation, marker, recovered, journal.current)
		if err == nil && mode == "cut" && phase == "before-mvcc-swap" {
			stopSnapshotCrashProcess()
		}
		return digest, err
	})
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), verify)
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	attachTestMVCCCertificate(t, &cfg, fixture.Receipt)
	journal = &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
	cfg.mvccStartupCertificate, cfg.mvccWALJournal = nil, journal
	if mode == "cut" {
		require.NoError(t, journal.initialize(t.Context()))
	}
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, e.Close()) }()
	require.Equal(t, "verify", mode)
	require.FileExists(t, filepath.Join(dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))
	value, err := st.GetAt(t.Context(), []byte("key"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("before"), value)
}
