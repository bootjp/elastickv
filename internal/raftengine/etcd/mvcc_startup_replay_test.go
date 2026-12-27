package etcd

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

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

func TestMVCCStartupRejectsPreActivationCheckpoint(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	for _, inline := range []bool{true, false} {
		dir := t.TempDir()
		seedMVCCStartupReplay(t, dir, inline, !inline)
		_, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
		require.ErrorContains(t, err, "no durable activation")
	}
}

func seedMVCCStartupReplay(t *testing.T, dir string, inline, config bool) {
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
	_, err = testMVCCActivationEntry(activation, boundary, entries)
	require.NoError(t, err)
}

func inlineMVCCStartupSnapshot(t *testing.T, dir string) {
	t.Helper()
	logger := zap.NewNop()
	snapshotter := snap.New(logger, filepath.Join(dir, snapDirName))
	selected, err := loadPersistedSnapshot(logger, filepath.Join(dir, walDirName), snapshotter)
	require.NoError(t, err)
	payload, err := openBaselineSnapshotPayload(dir, &selected)
	require.NoError(t, err)
	selected.Data, err = io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	require.NoError(t, snapshotter.SaveSnap(&selected))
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
	activation, receipt := seedMVCCStartupReceipt(t, dir)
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
	require.GreaterOrEqual(t, have, activation.Index)
	stages, err := filepath.Glob(filepath.Join(dir, "fsm.db-startup-replay-*"))
	require.NoError(t, err)
	require.Empty(t, stages)
}
