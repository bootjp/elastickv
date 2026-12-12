package server

import (
	"cmp"
	"os"
	"slices"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

type receivedGroupOpens map[uint64]*clusterbootstrap.GroupOpen

func (opens receivedGroupOpens) native(id uint64) *etcd.ReceivedSnapshotOpen {
	if group := opens[id]; group != nil {
		return group.Native
	}
	return nil
}

func (opens receivedGroupOpens) bootstrapSpecs() map[uint64]*clusterbootstrap.GroupBootstrapSpec {
	specs := make(map[uint64]*clusterbootstrap.GroupBootstrapSpec)
	for id, open := range opens {
		if open.Spec != nil {
			specs[id] = open.Spec
		}
	}
	return specs
}

func (opens receivedGroupOpens) close() error {
	var err error
	for id, open := range opens {
		err = errors.Join(err, open.Close())
		delete(opens, id)
	}
	return err
}

func prepareReceivedGroups(raftID, base string, groups []noderuntime.GroupSpec, multi, bootstrap bool, cfg noderuntime.BootstrapConfig) (receivedGroupOpens, error) {
	multi = noderuntime.EffectiveMultiDataDirs(groups, multi)
	ordered := slices.Clone(groups)
	slices.SortFunc(ordered, func(a, b noderuntime.GroupSpec) int { return cmp.Compare(a.ID, b.ID) })
	opens := make(receivedGroupOpens, len(groups))
	for _, group := range ordered {
		dir := noderuntime.GroupDataDir(base, raftID, group.ID, multi)
		spec, err := clusterbootstrap.LoadGroupBootstrapSpec(raftID, group, dir, cfg.PeerConfigDir)
		if err != nil {
			return nil, errors.Join(err, opens.close())
		}
		open, err := prepareReceivedGroup(raftID, dir, group, bootstrap, cfg, spec)
		if err != nil {
			return nil, errors.Join(err, opens.close())
		}
		opens[group.ID] = open
	}
	for _, group := range ordered {
		dir := noderuntime.GroupDataDir(base, raftID, group.ID, multi)
		if err := opens[group.ID].LockStore(dir, group.ID); err != nil {
			return nil, errors.Join(err, opens.close())
		}
	}
	return opens, nil
}

func prepareReceivedGroup(raftID, dir string, group noderuntime.GroupSpec, bootstrap bool, cfg noderuntime.BootstrapConfig, spec *clusterbootstrap.GroupBootstrapSpec) (*clusterbootstrap.GroupOpen, error) {
	start, peers, seed := noderuntime.BootstrapSettingsForGroup(cfg, group.ID, bootstrap)
	open, err := clusterbootstrap.PrepareGroupOpen(raftengine.FactoryConfig{LocalID: raftID, LocalAddress: group.Address, DataDir: dir, GroupID: group.ID, Bootstrap: start, Peers: peers, BootstrapSeed: seed, JoinAsLearner: cfg.JoinAsLearner}, spec, os.Getenv(mvccRecoveryProvisionDirEnv))
	return open, errors.WithStack(err)
}
