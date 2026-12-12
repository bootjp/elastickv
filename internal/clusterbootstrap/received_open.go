package clusterbootstrap

import (
	"bufio"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// GroupOpen keeps the two independent owners together during startup. Pebble
// takes the lifecycle lock at Open and the native factory consumes the root.
type GroupOpen struct {
	Native        *etcd.ReceivedSnapshotOpen
	Legacy        *encryptionwiring.LegacySelection
	Store         *store.PebbleLifecycle
	Exists        bool
	Spec          *GroupBootstrapSpec
	RegistryStage *encryptionwiring.PendingRegistryStage
}

func (g *GroupOpen) Close() error {
	var err error
	if g.Store != nil {
		err = g.Store.Close()
	}
	err = errors.Join(err, g.Legacy.Close())
	if g.Native != nil {
		err = errors.Join(err, g.Native.Close())
	}
	return err
}

func PrepareGroupOpen(cfg raftengine.FactoryConfig, spec *GroupBootstrapSpec, provisionDir string) (*GroupOpen, error) {
	open := etcd.OpenConfig{DataDir: cfg.DataDir, GroupID: cfg.GroupID, LocalID: cfg.LocalID, LocalAddress: cfg.LocalAddress,
		NodeID: etcd.DeriveNodeID(cfg.LocalID), Bootstrap: cfg.Bootstrap, JoinAsLearner: cfg.JoinAsLearner,
		Peers: configuredPeers(cfg.Peers), BootstrapSeed: configuredPeers(cfg.BootstrapSeed)}
	identity, err := spec.receivedOpenIdentity(cfg)
	if err != nil {
		return nil, err
	}
	open.NativeIdentity = identity
	if err := os.MkdirAll(cfg.DataDir, noderuntime.RaftDirPerm); err != nil {
		return nil, errors.WithStack(err)
	}
	group := &GroupOpen{Spec: spec}
	if err := group.prepareNative(open, provisionDir); err != nil {
		return nil, errors.Join(err, group.Close())
	}
	if err := spec.reclaimInspections(cfg.DataDir); err != nil {
		return nil, errors.Join(err, group.Close())
	}
	if spec == nil && group.Native.CommitIndex() == 0 {
		group.Legacy, err = encryptionwiring.SelectLegacyState(cfg.DataDir)
		if err != nil {
			return nil, errors.Join(err, group.Close())
		}
	}
	if group.Native.Pending() {
		if err := group.preparePending(cfg); err != nil {
			return nil, errors.Join(err, group.Close())
		}
	}
	return group, nil
}

func (g *GroupOpen) prepareNative(cfg etcd.OpenConfig, provisionDir string) error {
	var err error
	if cfg.GroupID == noderuntime.DedicatedTSORaftGroupID {
		g.Native, err = etcd.PrepareReceivedSnapshotOpen(cfg)
	} else {
		g.Native, err = etcd.PrepareDataGroupSnapshotOpen(cfg, provisionDir, func() (bool, error) {
			return g.recoverStore(filepath.Join(cfg.DataDir, "fsm.db"), false)
		})
	}
	return errors.WithStack(err)
}

func (spec *GroupBootstrapSpec) receivedOpenIdentity(cfg raftengine.FactoryConfig) (*etcd.WALIdentity, error) {
	if spec == nil {
		return nil, nil
	}
	identity, err := validateBootstrapStartup(spec.Config, spec.Intent, cfg)
	if err != nil {
		return nil, err
	}
	activation := spec.Config.Activation
	if len(activation) == 0 {
		return &identity, nil
	}
	manifest, err := loadTSORecoveryManifest(activation)
	if err != nil {
		return nil, err
	}
	identity.PreparationDigest, err = raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := validateBootstrapActivationRequest(activation, identity); err != nil {
		return nil, err
	}
	return &identity, nil
}

func (g *GroupOpen) preparePending(cfg raftengine.FactoryConfig) error {
	if g.Spec != nil {
		r, present, err := g.Native.Payload()
		if err != nil || !present {
			return errors.Join(raftbootstrap.ErrInconsistent, err)
		}
		if err := g.Spec.validateReceivedSnapshot(g.Native.Peers(), r); err != nil {
			return err
		}
	}
	if cfg.GroupID == noderuntime.DedicatedTSORaftGroupID {
		return nil
	}
	stage, err := encryptionwiring.PreparePendingRegistryStage(cfg.DataDir)
	g.RegistryStage = stage
	return errors.WithStack(err)
}

func (spec *GroupBootstrapSpec) validateReceivedSnapshot(peers []etcd.Peer, payload io.Reader) error {
	if err := spec.validateReceivedPeers(peers); err != nil {
		return err
	}
	return spec.validateSnapshotHeader(bufio.NewReader(payload))
}

func (spec *GroupBootstrapSpec) validateSnapshotHeader(r *bufio.Reader) error {
	if spec.Intent.Identity.Group == noderuntime.DedicatedTSORaftGroupID {
		if err := kv.ReadTSOControlSnapshotHeader(r); err != nil {
			return errors.WithStack(err)
		}
	} else {
		if err := spec.validateSnapshotCutover(r); err != nil {
			return err
		}
	}
	return errors.WithStack(store.ValidateControlSnapshotFormat(r))
}

func (spec *GroupBootstrapSpec) validateSnapshotCutover(r *bufio.Reader) error {
	_, cut, _, err := kv.ReadSnapshotHeaderWithCheckpoint(r)
	if err != nil {
		return errors.WithStack(err)
	}
	if spec.Domain == nil {
		return nil
	}
	var pinned uint64
	if enc := spec.Domain.Encryption; enc != nil {
		pinned = enc.wiring.RaftEnvelope.RaftEnvelopeCutoverIndex()
	}
	return errors.WithStack(encryptionwiring.CheckSnapshotCutover(cut, pinned, spec.Intent.Identity.Group))
}

func (spec *GroupBootstrapSpec) validateReceivedPeers(peers []etcd.Peer) error {
	provisions := bootstrapSessionNodes(spec.Config, spec.Intent.Identity.Group)
	local := false
	for _, peer := range peers {
		node, ok := provisions[peer.NodeID]
		if !ok || node.Address != peer.Address || node.Cluster != spec.Intent.Identity.Cluster || etcd.DeriveNodeID(peer.ID) != peer.NodeID {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		local = local || node == spec.Config.Local
	}
	if !local {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func configuredPeers(servers []raftengine.Server) []etcd.Peer {
	var peers []etcd.Peer
	for _, s := range servers {
		peers = append(peers, etcd.Peer{ID: s.ID, NodeID: etcd.DeriveNodeID(s.ID), Address: s.Address})
	}
	return peers
}

func (g *GroupOpen) LockStore(dir string, group uint64) error {
	name := "fsm.db"
	protectedTSO := group == noderuntime.DedicatedTSORaftGroupID
	if protectedTSO {
		if g.Spec == nil {
			return nil
		}
		name = DedicatedTSOControlStoreName
	}
	var err error
	g.Exists, err = g.recoverStore(filepath.Join(dir, name), protectedTSO || g.Native.Pending())
	if err != nil || !g.Exists {
		return err
	}
	return errors.WithStack(g.Store.InspectRecovery(g.validateStoreAppliedIndex))
}

func (g *GroupOpen) recoverStore(path string, required bool) (bool, error) {
	if g.Store == nil {
		var err error
		g.Store, err = store.AcquirePebbleLifecycle(path)
		if err != nil {
			return false, errors.WithStack(err)
		}
	}
	exists, err := g.Store.RecoverExisting(required)
	return exists, errors.WithStack(err)
}

func (g *GroupOpen) validateStoreAppliedIndex(st store.MVCCStore) error {
	reader, ok := st.(raftengine.AppliedIndexReader)
	if !ok {
		return errors.New("recovery store lacks an applied index reader")
	}
	index, present, err := reader.LastAppliedIndex()
	if err != nil {
		return errors.WithStack(err)
	}
	commit := g.Native.CommitIndex()
	if g.Legacy != nil {
		commit = g.Legacy.CommitIndex()
	}
	if present && index > commit {
		return errors.Errorf("durable applied index %d exceeds recovered commit %d", index, commit)
	}
	return nil
}

func (spec *GroupBootstrapSpec) reclaimInspections(dir string) error {
	if spec == nil {
		return nil
	}
	return errors.WithStack(kv.ReclaimBootstrapInspections(dir))
}
