package etcd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func useSmallMVCCStartupWAL(t *testing.T) {
	t.Helper()
	size := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 1 << 20
	t.Cleanup(func() { wal.SegmentSizeBytes = size })
}

func TestMVCCStartupReplaysAcrossActivationBeforeExchange(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	for _, tc := range []struct {
		name   string
		async  bool
		reject bool
		inline bool
		config bool
	}{
		{name: "sync"},
		{name: "async", async: true},
		{name: "async rewinds inline snapshot", async: true, inline: true},
		{name: "async recovers configuration", async: true, config: true},
		{name: "sync fails before exchange", reject: true},
		{name: "async fails before exchange", async: true, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, activation, receipt := seedMVCCStartupReplay(t, dir, tc.inline, tc.config)
			fsmDir := filepath.Join(dir, "fsm.db")
			st, err := store.OpenRecoveredRaftPebbleStore(fsmDir)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			reader := testutil.RequireType[raftengine.AppliedIndexReader](t, st)
			clock := kv.NewHLC()
			transport := NewGRPCTransport(nil)
			t.Cleanup(func() { require.NoError(t, transport.Close()) })
			verified := make(chan error, 1)
			verify := kv.WithAuthenticatedMVCCStartup(func(ctx context.Context, a store.MVCCActivation, index uint64) ([32]byte, error) {
				err := checkMVCCStartupReplayCut(ctx, st, reader, dir, f, a.Index, clock)
				verified <- err
				if err != nil {
					return [32]byte{}, err
				}
				return verifyMVCCStartupReplayFixture(ctx, dir, activation, a, index, receipt, tc.reject)
			})
			cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, clock, testMVCCActivationAuthorizer(), verify), transport)
			attachTestMVCCCertificate(t, &cfg, receipt)
			if tc.async {
				journal := &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
				require.NoError(t, journal.initialize(t.Context()))
				cfg.mvccStartupCertificate, cfg.mvccWALJournal, cfg.asyncMVCCStorage = nil, journal, true
			}
			node, err := Open(t.Context(), cfg)
			select {
			case verificationErr := <-verified:
				require.NoError(t, verificationErr)
			default:
				t.Fatalf("startup did not reach verification: %v", err)
			}
			if tc.reject {
				require.ErrorContains(t, err, "reject final authenticated cut")
				require.Nil(t, node)
				assertStartupIngressClosed(t, transport)
				require.NoFileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
				index, _, indexErr := reader.LastAppliedIndex()
				require.NoError(t, indexErr)
				require.Equal(t, f, index)
				require.Zero(t, clock.PhysicalCeiling())
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, node.Close()) }()
			checkPublishedMVCCStartupReplay(t, st, fsmDir, clock)
			if tc.config {
				conf, _, ok := node.NativeConfigurationSnapshot()
				require.True(t, ok)
				require.Contains(t, conf.Learners, raftengine.DeriveNodeID("learner"))
			}
			if tc.inline {
				require.NoError(t, node.Close())
				checkInlineMVCCStartupRestart(t, cfg, st, activation)
			}
		})
	}
}

func verifyMVCCStartupReplayFixture(ctx context.Context, dir string, activation, marker store.MVCCActivation,
	index uint64, receipt mvccWALRecoveryReceipt, reject bool,
) ([32]byte, error) {
	if reject {
		return [32]byte{}, errors.New("reject final authenticated cut")
	}
	return verifyMVCCStartupFixture(ctx, dir, activation, marker, index, receipt)
}

func checkPublishedMVCCStartupReplay(t *testing.T, st store.MVCCStore, fsmDir string, clock *kv.HLC) {
	t.Helper()
	require.FileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
	for i, expected := range []string{"checkpoint", "replayed legacy", "replayed v2"} {
		value, err := st.GetAt(t.Context(), []byte("key"), uint64(i+1))
		require.NoError(t, err)
		require.Equal(t, expected, string(value))
	}
	require.EqualValues(t, snapshotCrashCeiling, clock.PhysicalCeiling())
}

func checkInlineMVCCStartupRestart(t *testing.T, cfg OpenConfig, st store.MVCCStore, activation store.MVCCActivation) {
	t.Helper()
	dir := cfg.DataDir
	selected, err := loadPersistedSnapshot(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName))
	require.NoError(t, err)
	require.NotEmpty(t, selected.Data)
	require.False(t, isSnapshotToken(selected.Data), "the authenticated inline source must survive startup")
	cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(),
		kv.WithAuthenticatedMVCCStartup(func(ctx context.Context, a store.MVCCActivation, index uint64) ([32]byte, error) {
			return verifyMVCCStartupFixture(ctx, dir, activation, a, index, cfg.mvccWALJournal.current)
		}))
	cfg.Transport = nil
	restarted, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	require.NoError(t, restarted.Close())
}

func checkMVCCStartupReplayCut(ctx context.Context, live store.MVCCStore, reader raftengine.AppliedIndexReader,
	dir string, f, a uint64, clock *kv.HLC,
) error {
	index, _, err := reader.LastAppliedIndex()
	if err != nil || index != f || clock.PhysicalCeiling() != 0 {
		return errors.Join(errors.New("canonical FSM or live clock advanced during replay"), err)
	}
	value, err := live.GetAt(ctx, []byte("key"), 3)
	if err != nil || string(value) != "checkpoint" {
		return errors.Join(errors.New("canonical FSM changed before exchange"), err)
	}
	return checkMVCCStartupActivationFormat(dir, a)
}

func checkMVCCStartupActivationFormat(dir string, a uint64) error {
	files, err := filepath.Glob(filepath.Join(dir, "fsm.db-startup-replay-*", "candidate", "ELASTICKV-MVCC-FORMAT"))
	if err != nil || len(files) != 1 {
		return errors.Join(errors.New("expected one v2 startup candidate"), err)
	}
	body, err := os.ReadFile(files[0])
	if err != nil {
		return errors.WithStack(err)
	}
	var format store.MemComparableMigrationResult
	if err := json.Unmarshal(body, &format); err != nil {
		return errors.WithStack(err)
	}
	if format.Cut.AppliedIndex != a || format.Cut.RaftDigest != "" {
		return errors.New("candidate did not convert at exactly the activation cut")
	}
	return nil
}

func seedMVCCStartupReplay(t *testing.T, dir string, inline, config bool) (uint64, store.MVCCActivation, mvccWALRecoveryReceipt) {
	t.Helper()
	path := filepath.Join(dir, "fsm.db")
	st, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer()), nil)
	cfg.Bootstrap = true
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)

	coord := kv.NewCoordinatorWithEngine(nil, node)
	require.NoError(t, coord.ProposeHLCLease(t.Context(), snapshotCrashCeiling))
	f := writeSnapshotCrashValue(t, node, "checkpoint", 1).CommitIndex
	base := readMVCCStartupBase(t, st)

	writeSnapshotCrashValue(t, node, "replayed legacy", 2)
	conf, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	command, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{
		Lineage: [16]byte{1}, Configuration: conf, Authorization: []byte("test-all-members-and-drained-jobs"),
	})
	require.NoError(t, err)
	result, err := node.Propose(t.Context(), command)
	require.NoError(t, err)
	activation := testutil.RequireType[store.MVCCActivation](t, result.Response)
	if config {
		_, err := node.AddLearner(t.Context(), "learner", "127.0.0.1:7002", conf.Index)
		require.NoError(t, err)
	}
	c := writeSnapshotCrashValue(t, node, "replayed v2", 3).CommitIndex
	require.Less(t, f, activation.Index)
	require.Less(t, activation.Index, c)

	require.NoError(t, node.Close())
	require.NoError(t, st.Close())
	rewindMVCCStartupBase(t, path, base, f)
	if inline {
		inlineMVCCStartupSnapshot(t, dir)
	}

	boundary, entries, err := readMVCCWALRecoveryBoundary(t.Context(), dir)
	require.NoError(t, err)
	require.Equal(t, c, boundary.Commit)
	entry, err := testMVCCActivationEntry(activation, boundary, entries)
	require.NoError(t, err)
	receipt := mvccWALRecoveryReceipt{KeyID: "test-key", Binding: mvccWALRecoveryBinding{
		Replica: 1, Lineage: activation.Lineage, Generation: [16]byte{2},
	}, Activation: entry, Boundary: boundary}
	receipt.Tag, err = receipt.tag(testMVCCReceiptKey)
	require.NoError(t, err)
	return f, activation, receipt
}

func inlineMVCCStartupSnapshot(t *testing.T, dir string) {
	t.Helper()
	logger := zap.NewNop()
	snapDir := filepath.Join(dir, snapDirName)
	state, err := readWALRestoreState(logger, filepath.Join(dir, walDirName), snapDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, state.w.Close()) }()
	selected := &state.snapshot
	payload, err := openBaselineSnapshotPayload(dir, selected)
	require.NoError(t, err)
	selected.Data, err = io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	// Seed the historical inline form directly. The live writer preserves
	// the existing token descriptor when a save tries to rebind this cut.
	require.NoError(t, snap.New(logger, snapDir).SaveSnap(selected))
	require.NoError(t, state.w.SaveSnapshot(raftSnapshotMarker(selected)))
}

func readMVCCStartupBase(t *testing.T, st store.MVCCStore) []byte {
	t.Helper()
	snapshot, err := st.Snapshot()
	require.NoError(t, err)
	var base bytes.Buffer
	_, err = snapshot.WriteTo(&base)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	return base.Bytes()
}

func rewindMVCCStartupBase(t *testing.T, path string, base []byte, index uint64, options ...store.PebbleStoreOption) {
	t.Helper()
	require.NoError(t, os.RemoveAll(path))
	st, err := store.NewPebbleStore(path, options...)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface {
		RestoreWithRaftSnapshotCommitAt(r io.Reader, index uint64, commit func() error) error
	}](t, st).RestoreWithRaftSnapshotCommitAt(bytes.NewReader(base), index, nil))
	require.NoError(t, st.Close())
}

func TestMVCCStartupRejectsDifferentCommittedPayloadBeforeStaging(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	dir := t.TempDir()
	f, _, receipt := seedMVCCStartupReplay(t, dir, false, false)
	selected, err := readWALRestoreState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName))
	require.NoError(t, err)
	stage := filepath.Join(t.TempDir(), walDirName)
	entries := make([]*raftpb.Entry, len(selected.entries))
	for i := range selected.entries {
		entries[i] = proto.CloneOf(&selected.entries[i])
	}
	// Keep A, C, HardState and the snapshot unchanged. Replace only the
	// committed proposal bytes at C using a normal encoded WAL record.
	last := entries[len(entries)-1]
	require.Equal(t, receipt.Boundary.Commit, last.GetIndex())
	last.Data[len(last.Data)-1] ^= 1
	require.NoError(t, selected.w.Close())
	require.NoError(t, writeReceivedWAL(stage, nil, etcdraft.Ready{Snapshot: &selected.snapshot, HardState: &selected.hardState, Entries: entries}))
	require.NoError(t, os.RemoveAll(filepath.Join(dir, walDirName)))
	require.NoError(t, os.Rename(stage, filepath.Join(dir, walDirName)))

	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	verify := kv.WithAuthenticatedMVCCStartup(func(context.Context, store.MVCCActivation, uint64) ([32]byte, error) {
		t.Error("changed WAL reached final verification")
		return [32]byte{}, errors.New("unexpected replay")
	})
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verify), transport)
	attachTestMVCCCertificate(t, &cfg, receipt)
	node, err := Open(t.Context(), cfg)
	require.Nil(t, node)
	require.ErrorContains(t, err, "authenticate MVCC WAL before replay")
	assertStartupIngressClosed(t, transport)
	have, _, err := testutil.RequireType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
	require.NoError(t, err)
	require.Equal(t, f, have)
	stages, err := filepath.Glob(filepath.Join(dir, "fsm.db-startup-replay-*"))
	require.NoError(t, err)
	require.Empty(t, stages)
}

func TestMVCCStartupReplayDefersEncryptionChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		index  uint64
		stable bool
	}{
		{name: "already applied", index: 5, stable: true},
		{name: "committed rotation", index: 6},
		{name: "uncommitted rotation", index: 9, stable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := &raftpb.Entry{Index: proto.Uint64(tc.index), Type: raftpb.EntryNormal.Enum(),
				Data: encodeProposalEnvelope(1, []byte{fsmwire.OpRotation})}
			cfg := OpenConfig{mvccWALJournal: &mvccWALJournal{log: []*raftpb.Entry{entry}}}
			stable, err := startupReplayHasStableEncryption(cfg, 5, 8)
			require.NoError(t, err)
			require.Equal(t, tc.stable, stable)
		})
	}
}
