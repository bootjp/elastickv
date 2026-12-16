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

func (p appliedV4Participant) matches(id raftbootstrap.Identity, job uint64) bool {
	return p.id == id && job != 0 && p.group != nil
}

func (p appliedV4Participant) ReadV4PreparedCut(ctx context.Context, id raftbootstrap.Identity, job uint64) (store.V4PreparedCut, error) {
	engine := p.runtime.SnapshotEngine()
	if engine == nil || !p.matches(id, job) || p.group.Engine != engine {
		return store.V4PreparedCut{}, errors.WithStack(store.ErrMigrationOwnership)
	}
	index, err := p.group.MigrationAppliedBarrier(ctx)
	if err != nil {
		return store.V4PreparedCut{}, errors.Wrap(err, "V4 participant applied read")
	}
	if index == 0 || p.runtime.SnapshotEngine() != engine {
		return store.V4PreparedCut{}, errors.WithStack(store.ErrMigrationOwnership)
	}
	cut, err := p.reader.ReadV4PreparedCut(ctx, id, job)
	if err != nil || p.runtime.SnapshotEngine() != engine {
		return store.V4PreparedCut{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	return cut, nil
}
