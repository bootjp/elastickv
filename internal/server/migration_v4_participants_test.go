package server

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type v4ReadBarrier struct {
	raftengine.Engine
	index uint64
	err   error
}

func (b *v4ReadBarrier) LinearizableRead(context.Context) (uint64, error) { return b.index, b.err }

type v4CutProbe func()

func (p v4CutProbe) CheckV4AttemptReceipts(context.Context) error {
	p()
	return nil
}

func (p v4CutProbe) ReadV4PreparedCut(context.Context, raftbootstrap.Identity, uint64) (store.V4PreparedCut, error) {
	p()
	return store.V4PreparedCut{}, nil
}
func TestAppliedV4Participant(t *testing.T) {
	b := &v4ReadBarrier{}
	rt := &clusterbootstrap.GroupRuntime{GroupRuntime: &noderuntime.GroupRuntime{Engine: b}}
	id := raftbootstrap.Identity{Cluster: raftbootstrap.UUID{1}, Group: 7}
	calls := 0
	p := appliedV4Participant{rt, id, v4CutProbe(func() { calls++ }), &kv.ShardGroup{Engine: b}}
	read := func() error { _, err := p.ReadV4PreparedCut(t.Context(), id, 1); return err }
	require.Error(t, read())
	require.ErrorIs(t, p.CheckV4AttemptReceipts(t.Context(), id), store.ErrMigrationOwnership)
	b.index = 10
	b.err = context.Canceled
	require.ErrorIs(t, read(), context.Canceled)
	b.err = nil
	_, err := p.ReadV4PreparedCut(t.Context(), raftbootstrap.Identity{}, 1)
	require.Error(t, err)
	require.Zero(t, calls)
	require.NoError(t, read())
	require.Equal(t, 1, calls)
	require.NoError(t, p.CheckV4AttemptReceipts(t.Context(), id))
	require.Equal(t, 2, calls)
	p.reader = v4CutProbe(func() { rt.Engine = nil })
	require.ErrorIs(t, p.CheckV4AttemptReceipts(t.Context(), id), store.ErrMigrationOwnership)
	rt.Engine = b
	require.ErrorIs(t, read(), store.ErrMigrationOwnership)
}
