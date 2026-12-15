package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestOrdinaryColdActivationCheckpoint(t *testing.T) {
	for _, sst := range []bool{false, true} {
		t.Run(fmt.Sprintf("sst-%t", sst), func(t *testing.T) {
			t.Setenv("ELASTICKV_PEBBLE_SST_INGEST_SNAPSHOT", fmt.Sprint(sst))
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
			smallRestartWAL(t)
			base, configs := t.TempDir(), t.TempDir()
			raw, cfg := enablementPeerConfig(t)
			group := noderuntime.GroupSpec{ID: 1, Address: cfg.Local.Address}
			dir := enablementLegacyCutWithSetup(t, base, group, func(engine raftengine.Engine) {
				// The historical v1 CAS marker precedes the signed migration baseline.
				status := engine.Status()
				ctx := raftengine.WithVersionCASProof(t.Context(), raftengine.VersionCASProof{Term: status.Term, ConfigurationIndex: status.ConfigurationIndex})
				result, err := engine.Propose(ctx, []byte(raftengine.LegacyMigrationVersionIdentityFrame))
				require.NoError(t, err)
				require.Nil(t, result.Response)
			})
			manifest := enablementSignedBaseline(t, dir, cfg, group)
			raw.ActivationFile = filepath.Join(configs, "activation.bin")
			require.NoError(t, os.WriteFile(raw.ActivationFile, enablementMigrateAndCertify(t, dir, cfg, manifest), 0600))
			config, err := json.Marshal(raw)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(configs, "group-1.json"), config, 0600))
			predecessor := filepath.Join(t.TempDir(), "fsm.db")
			require.NoError(t, os.CopyFS(predecessor, os.DirFS(filepath.Join(dir, "fsm.db"))))
			node := enablementStartProtected(t, base, configs, group)
			meta := requireRestartType[store.RaftControlMetadataStore](t, node.runtime.Store)
			require.Eventually(t, func() bool { _, err := kv.ReadSlotPublication(t.Context(), meta, manifest.Identity); return err == nil }, enablementE2EWait, bootstrapE2EWaitInterval)
			stale := commitColdCheckpointCAS(t, node)
			checkSnapshotBodyCut(t, dir, stale, sst, 12)
			checkSnapshotBodyCut(t, dir, snapshotBody(t, node.runtime.StateMachine), sst, 13)
			require.Eventually(t, func() bool { return node.runtime.Engine.Status().LastSnapshotIndex == 13 }, enablementE2EWait, bootstrapE2EWaitInterval)
			node.close()
			db := filepath.Join(dir, "fsm.db")
			require.NoError(t, os.Rename(db, filepath.Join(t.TempDir(), "current")))

			cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(dir, "wal"))
			require.NoError(t, err)
			snaps := snap.New(zap.NewNop(), filepath.Join(dir, "snap"))
			desc, err := snaps.LoadNewestAvailable(cuts)
			require.NoError(t, err)
			require.EqualValues(t, 13, desc.Metadata.GetIndex())
			good := desc.Data
			t.Run("stale-body-restore", func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "fsm.db")
				require.NoError(t, os.CopyFS(path, os.DirFS(predecessor)))
				st, err := store.NewPebbleStore(path)
				require.NoError(t, err)
				defer func() { require.NoError(t, st.Close()) }()
				fsm := kv.NewBootstrapCheckpointFSM(st, nil, nil, nil)
				restore := requireRestartType[interface{ RestoreAt(uint64, io.Reader) error }](t, fsm)
				err = restore.RestoreAt(desc.Metadata.GetIndex(), bytes.NewReader(stale))
				require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
				require.ErrorContains(t, err, "body applied index 12 differs from selected cut 13")
				checkColdCheckpointStore(t, st, true, manifest)
			})
			for _, bad := range []bool{true, false} {
				t.Run(fmt.Sprintf("stale-%t", bad), func(t *testing.T) {
					t.Cleanup(func() {
						require.NoError(t, os.Rename(db, filepath.Join(t.TempDir(), "checked")))
					})
					require.NoError(t, os.CopyFS(db, os.DirFS(predecessor)))
					desc.Data = good
					if bad {
						desc.Data = stale
					}
					require.NoError(t, snaps.SaveSnap(desc))
					for range 2 {
						require.NoFileExists(t, filepath.Join(dir, restartPending))
						tracker := kv.NewActiveTimestampTracker()
						nodes, _, err := buildShardGroups(nil, "n1", base, []noderuntime.GroupSpec{group}, false, false, noderuntime.BootstrapConfig{PeerConfigDir: configs}, enablementFactory(), nil, kv.NewHLC(), tracker, nil, nil, "", encryptionwiring.WriteWiring{}, distribution.NewEngine())
						closeRaftGroupRuntimes(nodes)
						tracker.Close()
						if bad {
							require.ErrorContains(t, err, "descriptor body differs from WAL checkpoint")
						} else {
							require.NoError(t, err)
						}
						st, err := store.NewPebbleStore(db)
						require.NoError(t, err)
						checkColdCheckpointStore(t, st, bad, manifest)
						require.NoError(t, st.Close())
					}
				})
			}
		})
	}
}

func checkSnapshotBodyCut(t *testing.T, dir string, image []byte, sst bool, index uint64) {
	t.Helper()
	br := bufio.NewReader(bytes.NewReader(image))
	_, _, _, err := kv.ReadSnapshotHeaderWithCheckpoint(br)
	require.NoError(t, err)
	magic, err := br.Peek(8)
	require.NoError(t, err)
	want := "EKVPBBL1"
	if sst {
		want = "EKVSSTI1"
	}
	require.Equal(t, want, string(magic))
	require.NoError(t, kv.InspectBootstrapSnapshotBody(dir, br, nil, func(applied uint64, _ func([]byte) ([]byte, error)) error {
		require.Equal(t, index, applied)
		return nil
	}))
}

func commitColdCheckpointCAS(t *testing.T, node *enablementProtectedNode) []byte {
	t.Helper()
	engine := node.runtime.Engine
	propose := func(raw []byte) uint64 {
		ctx, finish, err := node.domain.OperationAdmission(t.Context(), 1, kv.AdmissionData)
		require.NoError(t, err)
		status := engine.Status()
		ctx = raftengine.WithVersionCASProof(ctx, raftengine.VersionCASProof{Term: status.Term, ConfigurationIndex: status.ConfigurationIndex})
		result, err := engine.Propose(ctx, raw)
		require.NoError(t, finish(err))
		require.Nil(t, result.Response)
		return result.CommitIndex
	}
	propose(kv.EncodeCommitTSFenceActivation())
	key := []byte("legacy-key")
	for engine.Status().AppliedIndex < 12 {
		_, err := node.coordinate.Dispatch(t.Context(), &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte("padding"), Value: []byte("pad")}}})
		require.NoError(t, err)
	}
	require.EqualValues(t, 12, engine.Status().AppliedIndex)
	stale := snapshotBody(t, node.runtime.StateMachine)
	version, found, err := node.runtime.Store.LatestCommitTS(t.Context(), key)
	require.NoError(t, err)
	require.True(t, found)
	ts := kv.NewHLC().Next()
	req, err := proto.Marshal(&pb.Request{IsTxn: true, Ts: ts, VersionCasGroupId: 1, ObservedRouteVersion: 1, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte("!txn|meta|"), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: key, CommitTS: ts + 1})},
		{Op: pb.Op_COMPARE_AND_SWAP, Key: key, Value: []byte("committed"), ExpectedCommitTs: version},
	}})
	require.NoError(t, err)
	require.EqualValues(t, 13, propose(append([]byte(raftengine.VersionCASFrame), req...)))
	enablementRead(t, node, "legacy-key", "committed")
	return stale
}

func checkColdCheckpointStore(t *testing.T, st store.MVCCStore, bad bool, manifest raftbootstrap.BaselineManifest) {
	t.Helper()
	value, err := st.GetAt(t.Context(), []byte("legacy-key"), ^uint64(0))
	require.NoError(t, err)
	if bad {
		require.Equal(t, "original-value", string(value))
		marker, known, err := requireRestartType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, known)
		require.Equal(t, manifest.CommitIndex, marker)
	} else {
		require.Equal(t, "committed", string(value))
	}
}
