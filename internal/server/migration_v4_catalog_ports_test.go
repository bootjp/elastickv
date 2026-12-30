package server

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4CatalogTerminalOwnerUsesCurrentEngine(t *testing.T) {
	t.Parallel()
	type fencedEngine struct {
		raftengine.Engine
		raftengine.TermFencedProposer
	}
	first, second := &fencedEngine{}, &fencedEngine{}
	runtime := &clusterbootstrap.GroupRuntime{
		GroupRuntime:    &noderuntime.GroupRuntime{Engine: first, Store: store.NewMVCCStore()},
		BootstrapDomain: &clusterbootstrap.BootstrapDomain{},
	}
	engine, _, ok := v4CatalogTerminalOwner(runtime)
	require.True(t, ok)
	require.Same(t, first, engine)

	runtime.Engine = struct{ raftengine.Engine }{first}
	_, _, ok = v4CatalogTerminalOwner(runtime)
	require.False(t, ok)
	runtime.Engine = second
	engine, _, ok = v4CatalogTerminalOwner(runtime)
	require.True(t, ok)
	require.Same(t, second, engine)
	runtime.BootstrapDomain = nil
	_, _, ok = v4CatalogTerminalOwner(runtime)
	require.False(t, ok)
}

func TestV4CatalogMissingMetadataErrors(t *testing.T) {
	t.Parallel()
	engine := struct {
		raftengine.Engine
		raftengine.TermFencedProposer
	}{}
	runtime := &clusterbootstrap.GroupRuntime{
		GroupRuntime:    &noderuntime.GroupRuntime{Engine: engine, Store: struct{ store.MVCCStore }{store.NewMVCCStore()}},
		BootstrapDomain: &clusterbootstrap.BootstrapDomain{},
	}
	op := raftbootstrap.OperationID{1}
	ctx := t.Context()
	_, err := proposeV4CatalogCommit(ctx, runtime, kv.MigrationV4CatalogCommand{Commit: &kv.V4CatalogCommit{}}, op)
	require.ErrorIs(t, err, distribution.ErrMigrationDecision)
	_, err = proposeV4CatalogAbort(ctx, runtime, kv.MigrationV4CatalogCommand{AbortJobID: 1}, op)
	require.ErrorIs(t, err, distribution.ErrMigrationDecision)
	_, err = proposeV4CatalogReservation(ctx, runtime, engine, kv.MigrationV4CatalogCommand{}, op, 1)
	require.ErrorIs(t, err, store.ErrNotSupported)
	_, err = proposeV4CatalogReservation(ctx, runtime, engine, kv.MigrationV4CatalogCommand{}, op, 0)
	require.ErrorIs(t, err, distribution.ErrMigrationDecision)
}
