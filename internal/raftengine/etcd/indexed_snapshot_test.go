package etcd

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type bootstrapIndexedOwner interface {
	store.IndexedOwnerSnapshotCapturer
	ValidateSnapshotMarker(uint64) error
}

type bootstrapIndexedBacking struct {
	store.MVCCStore
	owner     bootstrapIndexedOwner
	validated uint64
	cut       uint64
	err       error
}

func (s *bootstrapIndexedBacking) ValidateSnapshotMarker(index uint64) error {
	s.validated = index
	return s.owner.ValidateSnapshotMarker(index)
}

func (s *bootstrapIndexedBacking) CaptureOwnerSnapshotAt(index uint64) (store.Snapshot, error) {
	s.cut = index
	if s.err != nil {
		return nil, s.err
	}
	return s.owner.CaptureOwnerSnapshotAt(index)
}

func bootstrapDispatchStore(t *testing.T, mode string, injected error) (store.MVCCStore, *bootstrapIndexedBacking) {
	t.Helper()
	if mode != "pebble" && mode != "capture-error" {
		return store.NewMVCCStore(), nil
	}
	local, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	owner, ok := local.(bootstrapIndexedOwner)
	require.True(t, ok)
	probe := &bootstrapIndexedBacking{MVCCStore: local, owner: owner}
	if mode == "capture-error" {
		probe.err = injected
	}
	return probe, probe
}

func TestKVIndexedBootstrapDispatch(t *testing.T) {
	for _, mode := range []string{"memory", "pebble", "capture-error", "protected-memory"} {
		for _, routed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/routed=%t", mode, routed), func(t *testing.T) {
				injected := fmt.Errorf("indexed capture failed: %w", store.ErrNotSupported)
				local, probe := bootstrapDispatchStore(t, mode, injected)
				t.Cleanup(func() { require.NoError(t, local.Close()) })
				backing := local
				if routed {
					backing = kv.NewLeaderRoutedStore(backing, nil)
				}
				fsm := kv.NewKvFSMWithHLC(backing, kv.NewHLC())
				if mode == "protected-memory" {
					fsm = kv.NewBootstrapCheckpointFSM(backing, kv.NewHLC(), nil, nil)
				}
				root := t.TempDir()
				snapDir, imageDir := filepath.Join(root, snapDirName), filepath.Join(root, fsmSnapDirName)
				require.NoError(t, prepareDataDirs(root, snapDir, imageDir))
				st, err := bootstrapWalState(zap.NewNop(), filepath.Join(root, walDirName), snapDir, imageDir, fsm, []Peer{{NodeID: 1}})
				if probe != nil {
					require.EqualValues(t, 1, probe.validated)
					require.EqualValues(t, 1, probe.cut)
				}
				switch mode {
				case "protected-memory":
					require.ErrorIs(t, err, store.ErrNotSupported)
					require.Nil(t, st)
				case "capture-error":
					require.ErrorIs(t, err, injected)
					require.Nil(t, st)
				default:
					require.NoError(t, err)
					require.NoError(t, st.Persist.Close())
					require.EqualValues(t, 1, snapshotIndex(&st.LocalSnap))
				}
			})
		}
	}
}

// The image carries the cut at which it was frozen. The legacy methods
// reject every call so a missed dispatch cannot pass via the test fallback.
type indexedTestFSM struct {
	testStateMachine
	captures []uint64
	fences   []uint64
}

func (f *indexedTestFSM) SetDurableAppliedIndex(index uint64) error {
	f.fences = append(f.fences, index)
	return nil
}

func (f *indexedTestFSM) CaptureOwnerSnapshotAt(index uint64) (Snapshot, error) {
	f.captures = append(f.captures, index)
	return &testSnapshot{data: binary.BigEndian.AppendUint64(nil, index)}, nil
}

func (*indexedTestFSM) Snapshot() (Snapshot, error) { return nil, io.ErrUnexpectedEOF }
func (*indexedTestFSM) Restore(io.Reader) error     { return io.ErrUnexpectedEOF }
func (*indexedTestFSM) RestoreAt(index uint64, r io.Reader) error {
	var cut uint64
	if err := binary.Read(r, binary.BigEndian, &cut); err != nil {
		return err
	}
	if cut != index {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestIndexedSnapshotOwnerCuts(t *testing.T) {
	fsm := &indexedTestFSM{}
	e := newOwnedPipelineApplyWitness(t, fsm)
	e.peers = map[uint64]Peer{1: {Address: "one"}, 2: {Address: "two"}}
	const cut = uint64(3)
	require.NoError(t, e.storage.Append([]*raftpb.Entry{
		{Index: proto.Uint64(2), Term: proto.Uint64(2)},
		{Index: proto.Uint64(cut), Term: proto.Uint64(2)},
	}))
	check := func(s Snapshot, index uint64) {
		t.Helper()
		require.Equal(t, cut, index)
		var image bytes.Buffer
		_, err := s.WriteTo(&image)
		require.NoError(t, err)
		require.Equal(t, binary.BigEndian.AppendUint64(nil, cut), image.Bytes())
	}
	t.Run("sync", func(t *testing.T) {
		owner := &Engine{storage: e.storage, fsm: fsm, fsmSnapDir: e.fsmSnapDir, applied: cut}
		before := len(fsm.captures)
		req, err := owner.captureLocalSnapshotRequest(owner.applied)
		require.NoError(t, err)
		require.Equal(t, []uint64{cut}, fsm.captures[before:])
		check(req.snapshot, req.index)
		require.NoError(t, owner.closeLocalSnapshotLocked(req.snapshot))
	})
	t.Run("async-checkpoint", func(t *testing.T) {
		p := e.storagePipeline
		p.applyCursor = cut
		attempt := func() *pipelineSnapshotPlan {
			t.Helper()
			plan, err := e.newPipelineSnapshotPlan(nil)
			require.NoError(t, err)
			t.Cleanup(func() { e.retirePipelineSnapshot(plan) })
			done := make(chan error, 1)
			go func() { done <- p.executePipelineSnapshotApply(plan, pipelineCheckpointCapture) }()
			req, ok := awaitOwnedPipelineCompletion(t, p.apply).token.(*pipelineSnapshotRequest)
			require.True(t, ok)
			require.NoError(t, e.handlePipelineSnapshotRequest(req))
			require.NoError(t, <-done)
			return plan
		}

		captures, fences := len(fsm.captures), len(fsm.fences)
		require.Less(t, e.applied, cut)
		deferred := attempt()
		require.True(t, deferred.deferred)
		require.Nil(t, deferred.snapshot)
		require.Nil(t, deferred.lease.snapshot)
		require.Len(t, fsm.captures, captures)
		require.Len(t, fsm.fences, fences)

		e.setApplied(cut)
		plan := attempt()
		require.False(t, plan.deferred)
		require.Equal(t, []uint64{cut}, fsm.captures[captures:])
		require.Equal(t, []uint64{cut}, fsm.fences[fences:])
		check(plan.lease.snapshot, snapshotIndex(plan.snapshot))
		require.NoError(t, plan.lease.close())
	})
	t.Run("async-configuration", func(t *testing.T) {
		plan := &pipelineConfigurationPlan{configApplyPlan: configApplyPlan{index: cut},
			snapshotPlan: &pipelineSnapshotPlan{snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(cut)}}, lease: &pipelineSnapshotLease{}}}
		descriptor, err := capturePipelineConfiguration(pipelineConfigurationEnvironment{fsm: fsm}, plan)
		require.NoError(t, err)
		check(plan.snapshotPlan.lease.snapshot, snapshotIndex(descriptor))
		require.NoError(t, plan.snapshotPlan.lease.close())
	})
}

func TestStartupCleanupUsesLiteralOwnerDirectory(t *testing.T) {
	for _, tc := range []struct {
		name    string
		file    string
		cleanup func(string) error
	}{
		{"spool", "elastickv-etcd-snapshot-123", cleanupStaleSnapshotSpools},
		{"replace", metadataFileName + ".tmp-123", cleanupReplaceTempFiles},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			owned := filepath.Join(parent, "group[1]")
			sibling := filepath.Join(parent, "group1")
			for _, dir := range []string{owned, sibling} {
				require.NoError(t, os.Mkdir(dir, defaultDirPerm))
				require.NoError(t, os.WriteFile(filepath.Join(dir, tc.file), nil, defaultFilePerm))
			}
			require.NoError(t, tc.cleanup(owned))
			require.FileExists(t, filepath.Join(sibling, tc.file))
			require.NoFileExists(t, filepath.Join(owned, tc.file))
			link := filepath.Join(parent, "link")
			require.NoError(t, os.Symlink(sibling, link))
			require.Error(t, tc.cleanup(link))
			require.FileExists(t, filepath.Join(sibling, tc.file))
		})
	}
}

func TestWALPurgeRetainsAmbiguousEntries(t *testing.T) {
	dir := t.TempDir()
	old := writeDummyWALSegment(t, dir, 0, 0)
	tail := writeDummyWALSegment(t, dir, 2, 2)
	alias := filepath.Join(dir, "0000000000000001-0000000000000001.wal")
	require.NoError(t, os.Symlink(filepath.Join(dir, tail), alias))
	unknown := filepath.Join(dir, "recovery.wal")
	require.NoError(t, os.WriteFile(unknown, nil, defaultFilePerm))
	require.NoError(t, purgeOldWALFiles(dir, 1))
	require.NoFileExists(t, filepath.Join(dir, old))
	require.FileExists(t, filepath.Join(dir, tail))
	require.FileExists(t, alias)
	require.FileExists(t, unknown)
}

func TestSnapshotBackupRetainsUnexpectedDestination(t *testing.T) {
	dir, path := ordinaryBackupFixture(t)
	backup := path + pipelineSnapshotBackupSuffix
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.Rename(path, backup))
	target := filepath.Join(t.TempDir(), "unrelated")
	require.NoError(t, os.Symlink(target, path))
	require.ErrorIs(t, recoverPipelineSnapshotBackups(dir, nil, nil, nil), errInvalidStorageWork)
	retained, err := os.ReadFile(backup)
	require.NoError(t, err)
	require.Equal(t, original, retained)
	require.NoFileExists(t, target)
	got, err := os.Readlink(path)
	require.NoError(t, err)
	require.Equal(t, target, got)
}

func TestIndexedSnapshotRestoreChecksSelectedCut(t *testing.T) {
	const selected = uint64(10)
	for _, inline := range []bool{true, false} {
		for _, cut := range []uint64{selected - 1, selected} {
			dir := t.TempDir()
			body := binary.BigEndian.AppendUint64(nil, cut)
			data := body
			if !inline {
				crc, _ := writeFSMFileForTest(t, dir, selected, body)
				data = encodeSnapshotToken(selected, crc)
			}
			snap := raftTestSnapshot(selected, 2, []uint64{1}, data)
			fsm := &indexedTestFSM{}
			p, err := pinReceivedPayload(dir, &snap)
			require.NoError(t, err)
			state := &walRestoreState{snapshot: snap, payload: p}
			_, pinnedErr := restorePinnedSnapshot(fsm, state, selected, nil, nil)
			require.NoError(t, p.close())
			_, diskErr := restoreSnapshotState(fsm, snap, selected, dir, nil, nil)
			for _, err := range []error{pinnedErr, diskErr} {
				if cut == selected {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				}
			}
		}
	}
}
