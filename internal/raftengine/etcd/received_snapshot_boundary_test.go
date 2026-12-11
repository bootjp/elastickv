package etcd

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestReceivedInstallReadyBoundary(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"wrong-commit", "unstable", "committed-tail"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			rd := etcdraft.Ready{Snapshot: f.snapshot, HardState: proto.CloneOf(f.state)}
			switch mode {
			case "wrong-commit":
				rd.Commit = proto.Uint64(11)
			case "unstable":
				rd.Entries = nativeReceivedEntries(11, 11, 2)
			case "committed-tail":
				rd.CommittedEntries = nativeReceivedEntries(11, 11, 2)
			}
			require.ErrorContains(t, f.e.persistReady(rd), "isolate")
			require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			require.NoFileExists(t, filepath.Join(f.cfg.DataDir, snapDirName, "0000000000000002-000000000000000a.snap"))
			sm, ok := f.e.fsm.(*testStateMachine)
			require.True(t, ok)
			require.Empty(t, sm.Applied())
		})
	}
}

func TestReceivedInstallAdjacentNativeSteps(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	e := f.e
	e.rawNode = mustRawNode(t, e.storage, 1)
	e.raftCutoverIndex = orInertCutover(nil)
	// Enter the unary snapshot turn with a native Ready still outstanding.
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2)}))
	require.True(t, e.rawNode.HasReady())
	e.handleStep(raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Snapshot: f.snapshot})
	require.NoError(t, e.Err())
	require.False(t, e.rawNode.HasReady())
	require.EqualValues(t, 10, e.applied)
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	responses := e.peerDispatchers[2].normal
	var snapshotResponses int
	for len(responses) > 0 {
		msg := (<-responses).msg
		if msg.GetType() == raftpb.MsgAppResp {
			require.EqualValues(t, 10, msg.GetIndex())
			require.False(t, msg.GetReject())
			snapshotResponses++
		}
	}
	require.Equal(t, 1, snapshotResponses)
	next := nativeReceivedEntries(11, 12, 2)
	next[0].Data = encodeProposalEnvelope(0, []byte("tail"))
	e.handleStep(raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Index: proto.Uint64(10), LogTerm: proto.Uint64(2), Commit: proto.Uint64(11), Entries: next})
	require.NoError(t, e.drainReady())
	sm, ok := e.fsm.(*testStateMachine)
	require.True(t, ok)
	require.Equal(t, [][]byte{[]byte("received value"), []byte("tail")}, sm.Applied())
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.EqualValues(t, 11, p.CommitIndex())
	require.EqualValues(t, 10, p.SnapshotIndex())
	require.Len(t, p.selected.entries, 2)
	for i := range next {
		require.True(t, proto.Equal(&p.selected.entries[i], next[i]))
	}
}

func TestReceivedInstallJoinGenesis(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stop(t)
	f.cfg.DataDir = t.TempDir()
	f.cfg.Bootstrap = false
	boot, err := prepareOpenState(f.cfg)
	require.NoError(t, err)
	e := f.e
	e.dataDir = f.cfg.DataDir
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	e.storage, e.persist = boot.disk.Storage, boot.disk.Persist
	e.configIndex.Store(0)
	e.setApplied(0)
	r, image := f.stage(t)
	require.Zero(t, r.Before.Index)
	require.Zero(t, r.BeforeCommit)
	require.NoError(t, e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	node, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.EqualValues(t, 10, node.AppliedIndex())
	require.NoError(t, node.Close())
}

func TestReceivedInstallPreparationHint(t *testing.T) {
	smallReceivedWAL(t)
	dir := t.TempDir()
	actual := identityFixture()
	actual.PreparationDigest[0] = 3
	disk, err := persistBootState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), filepath.Join(dir, fsmSnapDirName), nil, persistedState{}, actual)
	require.NoError(t, err)
	require.NoError(t, disk.Persist.Close())
	hint := *actual
	hint.PreparationDigest = raftbootstrap.Digest{}
	cfg := OpenConfig{DataDir: dir, NativeIdentity: &hint, GroupID: actual.Identity.Group, NodeID: actual.NodeID, LocalID: "n7", LocalAddress: "local"}
	p, err := PrepareReceivedSnapshotOpen(cfg)
	require.NoError(t, err)
	require.Equal(t, actual, p.cfg.NativeIdentity)
	require.Zero(t, hint.PreparationDigest)
	cfg.ReceivedSnapshotOpen = p
	_, err = p.claim(cfg)
	require.ErrorIs(t, err, ErrWALIdentity)
	wrong := *actual
	wrong.PreparationDigest[0]++
	cfg.NativeIdentity = &wrong
	_, err = p.claim(cfg)
	require.ErrorIs(t, err, ErrWALIdentity)
	cfg.NativeIdentity = actual
	lease, err := p.claim(cfg)
	require.NoError(t, err)
	require.NoError(t, p.Close())
	require.NoError(t, lease.Close())
	hint.BaselineDigest[0]++
	cfg.NativeIdentity = &hint
	_, err = PrepareReceivedSnapshotOpen(cfg)
	require.ErrorIs(t, err, ErrWALIdentity)
}

func TestReceivedInstallAheadBeforeAnyRecovery(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"empty", "no-data", "inline", "namespace", "origin"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := OpenConfig{DataDir: dir, NodeID: 1, LocalID: "n1", LocalAddress: "local", Bootstrap: true}
			if mode == "origin" {
				dir, _ = prepareOriginFixture(t)
				cfg.DataDir = dir
				cfg.LocalAddress = "127.0.0.1:12001"
			} else {
				state := persistedState{}
				if mode != "empty" {
					s := raftTestSnapshot(1, 1, []uint64{1}, nil)
					if mode == "inline" || mode == "namespace" {
						s.Data = receivedValuePayload(t)
					}
					state.Snapshot = s
					state.HardState = testHardState(1, 1)
				}
				disk, err := persistBootState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), filepath.Join(dir, fsmSnapDirName), nil, state)
				require.NoError(t, err)
				require.NoError(t, disk.Persist.Close())
			}
			fsm := &receivedMarkerFSM{have: 101}
			cfg.StateMachine = fsm
			if mode == "namespace" {
				cfg.namespaceRecovery = func(context.Context, NamespaceRecoverySource) (uint64, bool, error) {
					t.Fatal("namespace verifier ran before marker guard")
					return 0, false, nil
				}
			}
			for _, pinned := range []bool{false, true} {
				if pinned {
					p, err := PrepareReceivedSnapshotOpen(cfg)
					require.NoError(t, err)
					cfg.ReceivedSnapshotOpen = p
				}
				node, err := Open(t.Context(), cfg)
				require.ErrorContains(t, err, "exceeds recovered commit")
				require.Nil(t, node)
				require.Zero(t, fsm.restores)
				require.EqualValues(t, 101, fsm.have)
			}
		})
	}
}

func TestReceivedInstallPinnedNames(t *testing.T) {
	smallReceivedWAL(t)
	for _, name := range []string{"descriptor", "payload", "wal"} {
		t.Run(name, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			crc, path := writeFSMFileForTest(t, f.e.fsmSnapDir, 10, f.snapshot.Data)
			f.snapshot.Data = encodeSnapshotToken(10, crc)
			r, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
			f.stop(t)
			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			defer p.Close()
			if name == "descriptor" {
				path = filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor)
			}
			if name == "wal" {
				path = receivedTestSegment(t, f.cfg.DataDir)
			}
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, os.Rename(path, filepath.Join(f.cfg.DataDir, "original-test")))
			require.NoError(t, os.WriteFile(path, data, 0600))
			fsm := &receivedMarkerFSM{}
			err = p.RestorePendingFSM(fsm)
			require.Error(t, err)
			require.Zero(t, fsm.restores)
			require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		})
	}
}
