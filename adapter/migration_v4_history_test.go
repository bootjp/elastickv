package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type v4HistoryStore struct {
	store.MVCCStore
	activation store.MVCCActivation
}

func (s v4HistoryStore) V4HistoryActivation(context.Context) (store.MVCCActivation, bool, error) {
	return s.activation, true, nil
}

func TestV4HistoryProposalAdmission(t *testing.T) {
	ctx := t.Context()
	a := store.MVCCActivation{Group: 1, Index: 9}
	i := &Internal{store: v4HistoryStore{activation: a}, migrationExportGroupID: 1}
	c := kv.MVCCHistoryHoldCommand{Phase: store.MVCCHistoryConfirm, Hold: store.MVCCHistoryHold{ConfigurationIndex: 3, Source: store.MigrationCaptureIdentity{SourceGroupID: 1}}}
	_, err := i.admitV4History(ctx, &c)
	require.ErrorIs(t, err, kv.ErrVersionCASUnavailable)
	proof := raftengine.VersionCASProof{Term: 1, ConfigurationIndex: 2}
	WithV4HistoryAdmission(func(ctx context.Context) (context.Context, error) {
		require.True(t, raftengine.RoutePreflightRequested(ctx))
		return raftengine.WithVersionCASProof(ctx, proof), nil
	})(i)
	_, err = i.admitV4History(ctx, &c)
	require.ErrorIs(t, err, kv.ErrMigrationConfigurationChanged)
	require.Nil(t, c.V4Activation)
	proof.ConfigurationIndex = 3
	admitted, err := i.admitV4History(ctx, &c)
	require.NoError(t, err)
	require.Equal(t, &a, c.V4Activation)
	got, ok := raftengine.VersionCASProposalProof(admitted)
	require.True(t, ok)
	require.Equal(t, proof, got)
	_, err = i.admitV4History(ctx, &c)
	require.ErrorIs(t, err, kv.ErrInvalidRequest)
}
