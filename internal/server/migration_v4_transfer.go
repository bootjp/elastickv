package server

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (p appliedV4Participant) V4Leader() bool {
	e := p.runtime.SnapshotEngine()
	return e != nil && p.group != nil && p.group.Engine == e && e.State() == raftengine.StateLeader
}

func (p appliedV4Participant) PreviewV4(ctx context.Context, c kv.V4TransferCommand, point store.V4ResumePoint) (store.V4ResumePoint, kv.V4TransferCommand, error) {
	var next kv.V4TransferCommand
	err := p.withAppliedRead(ctx, p.id, func(ctx context.Context) error {
		var err error
		point, next, err = c.PreviewV4Transfer(ctx, p.runtime.Store, p.id, point)
		return errors.WithStack(err)
	})
	return point, next, err
}

func (p appliedV4Participant) ProposeV4(ctx context.Context, c kv.V4TransferCommand) error {
	if !p.V4Leader() || p.runtime.BootstrapDomain == nil || p.runtime.VersionCASAdmission == nil {
		return errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	live, ok := p.runtime.SnapshotEngine().(interface{ RouteV4TrustDigest() [32]byte })
	if !ok || live.RouteV4TrustDigest() == [32]byte{} {
		return errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	payload, err := c.MarshalFrame()
	if err != nil {
		return errors.WithStack(err)
	}
	return proposeRouteFrame(raftengine.WithRoutePreflight(ctx), p.runtime, p.group.Proposer(), payload)
}
