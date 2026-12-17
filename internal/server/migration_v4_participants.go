package server

import (
	"context"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type appliedV4Participant struct {
	runtime *clusterbootstrap.GroupRuntime
	id      raftbootstrap.Identity
	reader  store.V4PreparedReader
	group   *kv.ShardGroup
}

func migrationV4Participants(runtimes []*clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup) adapter.V4ParticipantResolver {
	return func(group uint64) (raftbootstrap.Identity, store.V4PreparedReader, error) {
		for _, rt := range runtimes {
			if rt == nil || rt.GroupRuntime == nil || rt.Spec.ID != group || rt.BootstrapPeerConfig == nil || rt.BootstrapDomain == nil {
				continue
			}
			id := raftbootstrap.Identity{Group: group, Cluster: rt.BootstrapPeerConfig.Local.Cluster}
			native, ok := rt.StateMachine.(interface{ NativeGroupIdentity() raftbootstrap.Identity })
			reader, readable := rt.Store.(store.V4PreparedReader)
			if !ok || !readable || native.NativeGroupIdentity() != id {
				break
			}
			return id, appliedV4Participant{rt, id, reader, groups[group]}, nil
		}
		return raftbootstrap.Identity{}, nil, errors.Wrapf(store.ErrNotSupported, "V4 participant group %d", group)
	}
}

func (p appliedV4Participant) ReadV4PreparedCut(ctx context.Context, id raftbootstrap.Identity, job uint64) (store.V4PreparedCut, error) {
	if job == 0 {
		return store.V4PreparedCut{}, errors.WithStack(store.ErrMigrationOwnership)
	}
	var cut store.V4PreparedCut
	err := p.withAppliedRead(ctx, id, func() error {
		var err error
		cut, err = p.reader.ReadV4PreparedCut(ctx, id, job)
		return errors.WithStack(err)
	})
	if err != nil {
		return store.V4PreparedCut{}, err
	}
	return cut, nil
}

func (p appliedV4Participant) ReadV4TerminalCut(ctx context.Context, id raftbootstrap.Identity, job uint64, brackets []uint64) (store.V4PreparedCut, error) {
	reader, ok := p.reader.(store.V4TerminalReader)
	if !ok || job == 0 || len(brackets) == 0 {
		return store.V4PreparedCut{}, errors.WithStack(store.ErrNotSupported)
	}
	var cut store.V4PreparedCut
	err := p.withAppliedRead(ctx, id, func() error {
		var err error
		cut, err = reader.ReadV4TerminalCut(ctx, id, job, brackets)
		return errors.WithStack(err)
	})
	if err != nil {
		return store.V4PreparedCut{}, err
	}
	return cut, nil
}

func (p appliedV4Participant) CheckV4AttemptReceipts(ctx context.Context, id raftbootstrap.Identity) error {
	reader, ok := p.reader.(interface {
		CheckV4AttemptReceipts(context.Context) error
		CheckV4SplitActivation(context.Context, raftbootstrap.Identity) error
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return p.withAppliedRead(ctx, id, func() error {
		if err := reader.CheckV4SplitActivation(ctx, id); err != nil {
			return errors.WithStack(err)
		}
		return reader.CheckV4AttemptReceipts(ctx)
	})
}

func (p appliedV4Participant) withAppliedRead(ctx context.Context, id raftbootstrap.Identity, read func() error) error {
	engine := p.runtime.SnapshotEngine()
	if engine == nil || p.id != id || p.group == nil || p.group.Engine != engine {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	index, err := p.group.MigrationAppliedBarrier(ctx)
	if err != nil {
		return errors.Wrap(err, "V4 participant applied read")
	}
	if index == 0 || p.runtime.SnapshotEngine() != engine {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	err = read()
	if err != nil || p.runtime.SnapshotEngine() != engine {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return nil
}
