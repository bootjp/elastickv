package server

import (
	"context"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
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

func v4RootBarrier(rt *clusterbootstrap.GroupRuntime, group *kv.ShardGroup) func(context.Context) (uint64, error) {
	return func(ctx context.Context) (uint64, error) {
		owned, finish, err := enterV4Read(ctx, rt, group)
		if err != nil {
			return 0, errors.WithStack(err)
		}
		index, err := group.MigrationAppliedBarrier(owned)
		if err := finish(err); err != nil {
			return 0, errors.WithStack(err)
		}
		if group.Engine != rt.SnapshotEngine() {
			return 0, errors.WithStack(store.ErrMigrationOwnership)
		}
		return index, nil
	}
}

func enterV4Read(ctx context.Context, rt *clusterbootstrap.GroupRuntime, group *kv.ShardGroup) (context.Context, func(error) error, error) {
	domain := rt.BootstrapDomain
	if domain == nil || domain.Admission == nil || group == nil || group.Engine == nil || group.Engine != rt.SnapshotEngine() {
		return nil, nil, errors.WithStack(store.ErrNotSupported)
	}
	owned, finish, err := domain.Admission.Enter(ctx, raftadmission.Data, rt.Spec.ID)
	return owned, finish, errors.Wrap(err, "enter V4 applied read")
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
	err := p.withAppliedRead(ctx, id, func(ctx context.Context) error {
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
	err := p.withAppliedRead(ctx, id, func(ctx context.Context) error {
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
	return p.withAppliedRead(ctx, id, func(ctx context.Context) error {
		if err := reader.CheckV4SplitActivation(ctx, id); err != nil {
			return errors.WithStack(err)
		}
		return reader.CheckV4AttemptReceipts(ctx)
	})
}

func (p appliedV4Participant) CheckV4ActivationFence(ctx context.Context, id raftbootstrap.Identity, fence [32]byte) error {
	reader, ok := p.reader.(interface {
		CheckV4ActivationFence(context.Context, raftbootstrap.Identity, [32]byte) error
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return p.withAppliedRead(ctx, id, func(ctx context.Context) error {
		return reader.CheckV4ActivationFence(ctx, id, fence)
	})
}

func (p appliedV4Participant) withAppliedRead(ctx context.Context, id raftbootstrap.Identity, read func(context.Context) error) (err error) {
	if p.id != id || p.runtime.Spec.ID != id.Group {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	ctx, finish, err := enterV4Read(ctx, p.runtime, p.group)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = finish(err) }()
	engine := p.group.Engine
	index, err := p.group.MigrationAppliedBarrier(ctx)
	if err != nil {
		return errors.Wrap(err, "V4 participant applied read")
	}
	if index == 0 || p.runtime.SnapshotEngine() != engine {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	err = read(ctx)
	if err != nil || p.runtime.SnapshotEngine() != engine {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return nil
}
