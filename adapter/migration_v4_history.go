package adapter

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func WithV4HistoryAdmission(admit kv.VersionCASAdmission) InternalOption {
	return func(i *Internal) { i.v4HistoryAdmission = admit }
}

func (i *Internal) admitV4History(ctx context.Context, c *kv.MVCCHistoryHoldCommand) (context.Context, error) {
	if c.V4Activation != nil {
		return nil, errors.WithStack(kv.ErrInvalidRequest)
	}
	reader, ok := i.store.(interface {
		V4HistoryActivation(context.Context) (store.MVCCActivation, bool, error)
	})
	if c.Phase != store.MVCCHistoryConfirm || !ok {
		return ctx, nil
	}
	a, active, err := reader.V4HistoryActivation(ctx)
	if err != nil || !active {
		return ctx, errors.WithStack(err)
	}
	return i.bindV4HistoryProof(ctx, c, a)
}

func (i *Internal) bindV4HistoryProof(ctx context.Context, c *kv.MVCCHistoryHoldCommand, a store.MVCCActivation) (context.Context, error) {
	if a.Group != i.migrationExportGroupID || a.Group != c.Hold.Source.SourceGroupID || i.v4HistoryAdmission == nil {
		return nil, errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	admitted, err := i.v4HistoryAdmission(raftengine.WithRoutePreflight(ctx))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	proof, ok := raftengine.VersionCASProposalProof(admitted)
	if !ok || proof.ConfigurationIndex != c.Hold.ConfigurationIndex || proof.Term == 0 {
		return nil, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	c.V4Activation = &a
	return admitted, nil
}
