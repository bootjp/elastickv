package server

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraft "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

func TestTxnDecisionGCStartsByDefaultWithoutHLC(t *testing.T) {
	t.Setenv(txnDecisionGCEnv, "")
	t.Setenv(txnDecisionGCThroughEnv, "")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	const id, retained, committed = 1, 101, 200
	_, err = distribution.NewCatalogStore(st).Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: id}})
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, []byte("watermark"), []byte("ok"), committed, 0))
	retention, ok := st.(store.RetentionController)
	require.True(t, ok)
	retention.SetMinRetainedTS(retained)

	factory := etcdraft.NewFactory(etcdraft.FactoryConfig{TickInterval: 10 * time.Millisecond, HeartbeatTick: 1, ElectionTick: 10})
	peer := raftengine.Server{ID: "decision-gc", Address: "decision-gc"}
	rt, err := factory.Create(raftengine.FactoryConfig{GroupID: id, LocalID: peer.ID, LocalAddress: peer.Address,
		DataDir: t.TempDir(), Peers: []raftengine.Server{peer}, Bootstrap: true,
		StateMachine: kv.NewKvFSMWithHLC(st, nil, kv.WithRouteHistory(nil, id))})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, rt.Engine.Close())
		if rt.Close != nil {
			require.NoError(t, rt.Close())
		}
	})

	var workers errgroup.Group
	defer func() {
		stop()
		require.NoError(t, workers.Wait())
	}()
	cfg := noderuntime.RuntimeConfig{Groups: []noderuntime.GroupSpec{{ID: id}}, DefaultGroup: id}
	require.NoError(t, startTxnDecisionGC(ctx, &workers, cfg, map[uint64]*kv.ShardGroup{id: {Engine: rt.Engine, Store: st}}, nil, nil))
	reader, ok := st.(store.TxnDecisionGCReader)
	require.True(t, ok)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		state, err := reader.TxnDecisionGCState(ctx)
		require.NoError(c, err)
		require.EqualValues(c, retained-1, state.Floor)
	}, 10*time.Second, 20*time.Millisecond)
}
