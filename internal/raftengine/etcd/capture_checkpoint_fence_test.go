package etcd

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestBootstrapOriginalAppliedMarker(t *testing.T) {
	for _, width := range []int{7, 9, 0} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			key := []byte("_meta_applied_index")
			raw := make([]byte, width)
			if width != 0 {
				db, err := pebble.Open(dir, &pebble.Options{FormatMajorVersion: pebble.FormatVirtualSSTables})
				require.NoError(t, err)
				require.NoError(t, db.Set(key, raw, pebble.Sync))
				require.NoError(t, db.Close())
			}
			st, err := store.NewPebbleStore(dir)
			require.NoError(t, err)
			fsm := kv.NewKvFSMWithHLC(kv.NewLeaderRoutedStore(st, nil), kv.NewHLC())
			root := t.TempDir()
			snapDir, imageDir := filepath.Join(root, snapDirName), filepath.Join(root, fsmSnapDirName)
			require.NoError(t, prepareDataDirs(root, snapDir, imageDir))
			state, err := bootstrapWalState(zap.NewNop(), filepath.Join(root, walDirName), snapDir, imageDir, fsm, []Peer{{NodeID: 1}})
			if state != nil {
				require.NoError(t, state.Persist.Close())
			}
			_, configErr := st.GetAt(t.Context(), store.MigrationConfigurationIndexKey(), ^uint64(0))
			require.NoError(t, st.Close())
			if width == 0 {
				require.NoError(t, err)
				require.NoError(t, configErr)
				require.EqualValues(t, 1, snapshotIndex(&state.LocalSnap))
				return
			}
			require.ErrorContains(t, err, fmt.Sprintf("%d bytes", width))
			require.Nil(t, state)
			require.ErrorIs(t, configErr, store.ErrKeyNotFound)
			for _, path := range []string{snapDir, imageDir} {
				files, err := os.ReadDir(path)
				require.NoError(t, err)
				require.Empty(t, files)
			}
			db, err := pebble.Open(dir, &pebble.Options{ReadOnly: true})
			require.NoError(t, err)
			value, closer, err := db.Get(key)
			require.NoError(t, err)
			require.Equal(t, raw, value)
			require.NoError(t, closer.Close())
			require.NoError(t, db.Close())
		})
	}
}

type legacyCheckpointFSM struct {
	StateMachine
	raftengine.AppliedIndexWriter
}

func TestPipelineCheckpointMarkerSync(t *testing.T) {
	t.Setenv("ELASTICKV_FSM_SYNC_MODE", "nosync")
	for _, path := range []string{"regular", "regular-encrypted", "regular-owner-behind", "configuration"} {
		for _, indexed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/indexed=%t", path, indexed), func(t *testing.T) {
				var st store.MVCCStore
				if path == "regular-encrypted" {
					st = newAsyncNativeEncryptedStore(t, t.TempDir(), 1, 1, &asyncNativeEncryptionObserver{})
				} else {
					var err error
					st, err = store.NewPebbleStore(t.TempDir())
					require.NoError(t, err)
				}
				t.Cleanup(func() { require.NoError(t, st.Close()) })
				var fsm StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC())
				if !indexed {
					writer, ok := st.(raftengine.AppliedIndexWriter)
					require.True(t, ok)
					fsm = legacyCheckpointFSM{fsm, writer}
				}
				e := newOwnedPipelineApplyWitness(t, fsm)
				e.peers = map[uint64]Peer{1: {Address: "one"}, 2: {Address: "two"}}
				const cut = uint64(2)
				require.NoError(t, e.storage.Append([]*raftpb.Entry{{Index: proto.Uint64(cut), Term: proto.Uint64(2)}}))
				require.NoError(t, st.ApplyMutationsRaftAt(t.Context(), []*store.KVPairMutation{
					{Op: store.OpTypePut, Key: []byte("row"), Value: []byte("cut")},
				}, nil, 2, 2, cut))
				reader, ok := st.(raftengine.AppliedIndexReader)
				require.True(t, ok)
				index, present, err := reader.LastAppliedIndex()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, cut, index)
				metrics, ok := st.(interface{ Metrics() *pebble.Metrics })
				require.True(t, ok)
				syncs := func(t require.TestingT) uint64 {
					var metric dto.Metric
					require.NoError(t, metrics.Metrics().LogWriter.FsyncLatency.Write(&metric))
					return metric.GetHistogram().GetSampleCount()
				}
				before := syncs(t)
				plan, err := e.newPipelineSnapshotPlan(nil)
				require.NoError(t, err)
				defer e.retirePipelineSnapshot(plan)
				if path == "configuration" {
					plan.snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(cut)}}
					got, err := capturePipelineConfiguration(pipelineConfigurationEnvironment{fsm: fsm}, &pipelineConfigurationPlan{
						configApplyPlan: configApplyPlan{index: cut}, snapshotPlan: plan,
					})
					require.NoError(t, err)
					require.Same(t, plan.snapshot, got)
				} else {
					p := e.storagePipeline
					p.applyCursor = cut
					// Regular capture requires the owner to have published the worker's cut.
					if path != "regular-owner-behind" {
						e.setApplied(cut)
					}
					done := make(chan error, 1)
					go func() { done <- p.executePipelineSnapshotApply(plan, pipelineCheckpointCapture) }()
					req, ok := awaitOwnedPipelineCompletion(t, p.apply).token.(*pipelineSnapshotRequest)
					require.True(t, ok)
					require.NoError(t, e.handlePipelineSnapshotRequest(req))
					require.NoError(t, <-done)
					if path == "regular-owner-behind" {
						require.True(t, plan.deferred)
						require.Nil(t, plan.snapshot)
						require.Nil(t, plan.lease.snapshot)
						require.Equal(t, before, syncs(t))
						return
					}
				}
				require.False(t, plan.deferred)
				require.Equal(t, cut, snapshotIndex(plan.snapshot))
				require.NotNil(t, plan.lease.snapshot)
				require.NoError(t, plan.lease.close())
				// Pebble can wake the Sync waiter before recording the fsync sample.
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					require.EqualValues(c, 1, syncs(c)-before)
				}, time.Second, time.Millisecond)
			})
		}
	}
}
