package etcd

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func openPhysicalCleanupFixture(t *testing.T, name string) (string, *walRestoreState) {
	t.Helper()
	dir := t.TempDir()
	z, err := zip.OpenReader(filepath.Join("testdata", "physical-cleanup", name+".zip"))
	require.NoError(t, err)
	require.NoError(t, os.CopyFS(dir, z))
	require.NoError(t, z.Close())
	w, err := readWALRestoreState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName))
	require.NoError(t, err)
	require.NoError(t, w.w.Close())
	require.NotZero(t, w.snapshot.GetMetadata().GetIndex())
	if name == "after" {
		require.Empty(t, w.entries)
		require.Equal(t, w.hardState.GetCommit(), w.snapshot.GetMetadata().GetIndex())
	} else {
		require.Len(t, w.entries, 1)
		require.Equal(t, w.hardState.GetCommit(), w.entries[0].GetIndex())
		_, payload, decoded := decodeProposalEnvelope(w.entries[0].GetData())
		require.True(t, decoded)
		if name == "encrypted-before" {
			payload, err = encryption.UnwrapRaftPayload(physicalCleanupFixtureCipher(t), payload)
			require.NoError(t, err)
		}
		require.NotEmpty(t, payload)
		require.Equal(t, byte(0x0d), payload[0])
	}
	return dir, w
}

func physicalCleanupFixtureCipher(t *testing.T) *encryption.Cipher {
	t.Helper()
	keys := encryption.NewKeystore()
	require.NoError(t, keys.Set(7, bytes.Repeat([]byte{7}, encryption.KeySize)))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	return cipher
}

func requirePhysicalCleanupImage(t *testing.T, st store.MVCCStore, commit uint64) {
	t.Helper()
	_, err := st.GetAt(t.Context(), []byte("n"), 10)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	value, err := st.GetAt(t.Context(), []byte("o"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), value, "applying the same page twice deletes the next row")
	reader := testutil.RequireType[store.RaftControlMetadataReader](t, st)
	for _, key := range []string{"version-retirement/v1", "version-adoption/v1"} {
		_, err := reader.ReadRaftControlMetadata(t.Context(), []byte(key))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
	index, known, err := testutil.RequireType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	require.GreaterOrEqual(t, index, commit)
}

func TestPhysicalCleanupNativeRecovery(t *testing.T) {
	for _, cut := range []string{"before", "after", "encrypted-before"} {
		t.Run(cut, func(t *testing.T) {
			dir, w := openPhysicalCleanupFixture(t, cut)
			for range 2 {
				st, _, cfg := openSnapshotCrashStore(t, dir)
				if cut == "encrypted-before" {
					cfg.RaftCipher, cfg.RaftCutoverIndex = physicalCleanupFixtureCipher(t), func() uint64 { return 1 }
				}
				node, err := Open(t.Context(), cfg)
				require.NoError(t, err)
				require.Eventually(t, func() bool { return node.AppliedIndex() >= w.hardState.GetCommit() }, 5*time.Second, 10*time.Millisecond)
				require.NoError(t, node.Close())
				requirePhysicalCleanupImage(t, st, w.hardState.GetCommit())
				require.NoError(t, st.Close())
			}
		})
	}
}

func TestPhysicalCleanupFreshLearner(t *testing.T) {
	_, w := openPhysicalCleanupFixture(t, "before")
	id := raftengine.DeriveNodeID("learner")
	snap := &w.snapshot
	require.Contains(t, snap.GetMetadata().GetConfState().GetLearners(), id)
	dir := t.TempDir()
	st, _, cfg := openSnapshotCrashStore(t, dir)
	cfg.NodeID, cfg.LocalID, cfg.LocalAddress, cfg.JoinAsLearner = id, "learner", "127.0.0.1:7002", true
	cfg.Peers = []Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}, {NodeID: id, ID: cfg.LocalID, Address: cfg.LocalAddress, Suffrage: SuffrageLearner}}
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	closeLearner := sync.OnceFunc(func() {
		require.NoError(t, node.Close())
		require.NoError(t, st.Close())
	})
	defer closeLearner()
	send := func(msg raftpb.Message) {
		msg.From, msg.To, msg.Term = proto.Uint64(1), proto.Uint64(id), proto.Uint64(w.hardState.GetTerm())
		require.NoError(t, node.handleTransportMessage(t.Context(), msg))
	}
	send(raftpb.Message{Type: raftpb.MsgSnap.Enum(), Snapshot: snap})
	cut := snap.GetMetadata().GetIndex()
	require.Eventually(t, func() bool { return node.AppliedIndex() == cut }, 30*time.Second, 10*time.Millisecond)
	value, err := st.GetAt(t.Context(), []byte("n"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("first"), value)
	send(raftpb.Message{Type: raftpb.MsgApp.Enum(), Index: proto.Uint64(cut), LogTerm: proto.Uint64(snap.GetMetadata().GetTerm()),
		Entries: []*raftpb.Entry{&w.entries[0]}, Commit: proto.Uint64(w.hardState.GetCommit())})
	require.Eventually(t, func() bool { return node.AppliedIndex() == w.hardState.GetCommit() }, 30*time.Second, 10*time.Millisecond)
	requirePhysicalCleanupImage(t, st, w.hardState.GetCommit())
	closeLearner()
	reopened, _, next := openSnapshotCrashStore(t, dir)
	defer func() { require.NoError(t, reopened.Close()) }()
	next.NodeID, next.LocalID, next.LocalAddress = cfg.NodeID, cfg.LocalID, cfg.LocalAddress
	next.Peers, next.JoinAsLearner = cfg.Peers, true
	node, err = Open(t.Context(), next)
	require.NoError(t, err)
	require.NoError(t, node.Close())
	requirePhysicalCleanupImage(t, reopened, w.hardState.GetCommit())
}
