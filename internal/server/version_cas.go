package server

import (
	"context"
	"log/slog"
	"time"

	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const versionCASProbeTimeout = 2 * time.Second
const versionCASActivationTimeout = 6 * time.Second

var errVersionCASActivationRejected = errors.New("fixed ownership activation rejected by the state machine")

func configureProtectedShardNetwork(ctx context.Context, flags *Flags, cfg noderuntime.RuntimeConfig, runtimes []*clusterbootstrap.GroupRuntime, shards *kv.ShardStore, groups map[uint64]*kv.ShardGroup, cleanup *internalutil.CleanupStack) (*clusterbootstrap.BootstrapNetwork, error) {
	network, err := clusterbootstrap.ConfigureBootstrapNetwork(ctx, runtimes, shards, groups, cleanup)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := configureVersionCAS(ctx, flags, cfg, runtimes, groups, cleanup); err != nil {
		return nil, err
	}
	return network, nil
}

func configureVersionCAS(ctx context.Context, flags *Flags, cfg noderuntime.RuntimeConfig, runtimes []*clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup, cleanup *internalutil.CleanupStack) error {
	enabled := flags.consistency.versionCAS
	multi := noderuntime.EffectiveMultiDataDirs(cfg.Groups, cfg.Multi)
	if enabled {
		dataGroups := 0
		for _, rt := range runtimes {
			if rt.Spec.ID != noderuntime.DedicatedTSORaftGroupID {
				dataGroups++
			}
		}
		if dataGroups != 1 {
			return errors.Wrap(kv.ErrVersionCASUnavailable, "version CAS requires one fixed data group")
		}
	}
	for _, rt := range runtimes {
		if rt.Spec.ID == noderuntime.DedicatedTSORaftGroupID {
			continue
		}
		dir := noderuntime.GroupDataDir(flags.raft.dataDir, flags.raft.id, rt.Spec.ID, multi)
		if err := configureVersionCASGroup(ctx, rt, groups[rt.Spec.ID], dir, flags.raft.id, enabled, cleanup); err != nil {
			return errors.Wrapf(err, "configure version CAS for group %d", rt.Spec.ID)
		}
	}
	return nil
}

func unsupportedVersionCASGroup(enabled bool, reason string) error {
	if enabled {
		return errors.Wrap(kv.ErrVersionCASUnavailable, reason)
	}
	return nil
}

func configureVersionCASGroup(ctx context.Context, rt *clusterbootstrap.GroupRuntime, group *kv.ShardGroup, dir, localID string, enabled bool, cleanup *internalutil.CleanupStack) error {
	if rt.BootstrapNetwork == nil || rt.BootstrapPeerConfig == nil {
		return unsupportedVersionCASGroup(enabled, "no protected runtime network")
	}
	rewound, err := etcdraftengine.HasExternalRestoreOrigin(dir)
	if err != nil {
		return errors.Wrap(err, "check restore origin")
	}
	if rewound {
		return unsupportedVersionCASGroup(enabled, "group descends from an external snapshot restore")
	}
	// Capability attests replay support for both reserved frames even
	// while the replica's own proposal admission is disabled.
	_, canApply := rt.Store.(store.RaftEntryApplier)
	_, hasMetadata := rt.Store.(store.RaftControlMetadataStore)
	if !canApply || !hasMetadata {
		return unsupportedVersionCASGroup(enabled, "group lacks replicated metadata storage")
	}
	native, ok := rt.StateMachine.(interface{ NativeGroupIdentity() raftbootstrap.Identity })
	if !ok || native.NativeGroupIdentity() != (raftbootstrap.Identity{Cluster: rt.BootstrapPeerConfig.Local.Cluster, Group: rt.Spec.ID}) {
		return unsupportedVersionCASGroup(enabled, "FSM is not bound to the protected data group")
	}
	rt.VersionCASCapable = true
	if !enabled {
		return nil
	}
	return installVersionCASAdmission(ctx, rt, group, localID, cleanup)
}

func installVersionCASAdmission(ctx context.Context, rt *clusterbootstrap.GroupRuntime, group *kv.ShardGroup, localID string, cleanup *internalutil.CleanupStack) error {
	if group == nil || rt.BootstrapDomain == nil || rt.BootstrapDomain.Admission == nil || rt.PublicReady == nil {
		return errors.Wrap(kv.ErrVersionCASUnavailable, "data group is not configured")
	}
	proxy, ok := group.Txn.(*kv.LeaderProxy)
	if !ok {
		return errors.Wrap(kv.ErrVersionCASUnavailable, "data group has no leader proxy")
	}
	gate := versionCASGate{
		engine:    group.Engine,
		proposer:  group.Proposer(),
		fence:     func(ctx context.Context) (bool, error) { return kv.CommitTSFenceEnabled(ctx, rt.Store) },
		identity:  func(ctx context.Context) (bool, error) { return kv.MigrationVersionIdentityEnabled(ctx, rt.Store) },
		localID:   localID,
		checkPeer: versionCASPeerCheck(rt),
		stableConfiguration: func(index uint64) bool {
			return rt.BootstrapNetwork.HasStableConfiguration(rt.Spec.ID, index)
		},
	}
	rt.VersionCASAdmission = gate.admit
	proxy.ConfigureVersionCASAdmission(gate.admit)
	group.ConfigureVersionReadAdmission(gate.admitRead)
	gate.startActivation(ctx, rt, cleanup)
	return nil
}

type versionCASGate struct {
	engine              raftengine.Engine
	proposer            raftengine.Proposer
	fence               func(context.Context) (bool, error)
	identity            func(context.Context) (bool, error)
	localID             string
	checkPeer           func(context.Context, raftengine.Server, uint64, uint64) (<-chan struct{}, error)
	stableConfiguration func(uint64) bool
}

func (g versionCASGate) admit(ctx context.Context) (context.Context, error) {
	proof, err := g.prove(ctx)
	if err != nil {
		return nil, err
	}
	active, err := g.identity(proof)
	if err != nil || !active {
		return nil, errors.Wrap(errors.Join(kv.ErrVersionCASUnavailable, err), "fixed ownership is not active")
	}
	return proof, nil
}

func (g versionCASGate) admitRead(ctx context.Context) error {
	admitted, err := g.admit(ctx)
	if err != nil {
		return err
	}
	proof, _ := raftengine.VersionCASProposalProof(admitted)
	st := g.engine.Status()
	if !g.configurationReady(st) || st.Term != proof.Term || st.ConfigurationIndex != proof.ConfigurationIndex || !proof.PeerSessionsCurrent() {
		return errors.Wrap(kv.ErrVersionCASUnavailable, "membership or leadership changed during token admission")
	}
	return nil
}

// Only the operator's startup flag can initiate the irreversible marker.
// Wait for the protected listeners, the fence and a stable leader.
func (g versionCASGate) startActivation(parent context.Context, rt *clusterbootstrap.GroupRuntime, cleanup *internalutil.CleanupStack) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	cleanup.Add(func() { cancel(); <-done })
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if rt.PublicReady() && g.tryActivation(ctx, rt.BootstrapDomain.Admission) {
					return
				}
			}
		}
	}()
}

func (g versionCASGate) tryActivation(parent context.Context, admission *raftadmission.Arbiter) bool {
	ctx, cancel := context.WithTimeout(parent, versionCASActivationTimeout)
	defer cancel()
	if active, err := g.identity(ctx); err != nil || active {
		return err == nil && active
	}
	owned, op, err := admission.Begin(ctx, raftadmission.Data)
	if err != nil {
		return false
	}
	proof, err := g.prove(owned)
	if err == nil {
		err = g.proposeActivationIfNeeded(proof)
	}
	err = clusterbootstrap.FinishBootstrapIngress(op, err)
	if errors.Is(err, errVersionCASActivationRejected) {
		slog.Warn("Version CAS remains disabled; check group eligibility before restarting", "error", err)
		return true
	}
	return err == nil
}

func (g versionCASGate) proposeActivationIfNeeded(ctx context.Context) error {
	active, err := g.identity(ctx)
	if err != nil {
		return errors.Join(kv.ErrVersionCASUnavailable, err)
	}
	if active {
		return nil
	}
	result, err := g.proposer.Propose(ctx, kv.EncodeMigrationVersionIdentityActivation())
	if err != nil {
		return errors.Wrap(errors.Join(kv.ErrVersionCASUnavailable, err), "activate migration version identity")
	}
	if result == nil || result.CommitIndex == 0 {
		return errors.Wrap(kv.ErrVersionCASUnavailable, "migration version identity activation did not apply")
	}
	if result.Response != nil {
		return errVersionCASActivationRejected
	}
	active, err = g.identity(ctx)
	if err != nil || !active {
		return errors.Wrap(errors.Join(kv.ErrVersionCASUnavailable, err), "migration version identity activation is absent")
	}
	return nil
}

func (g versionCASGate) requireCommitFence(ctx context.Context) error {
	active, err := g.fence(ctx)
	if err != nil || !active {
		return errors.Wrap(errors.Join(kv.ErrVersionCASUnavailable, err), "commit-ts fence is inactive")
	}
	return nil
}

func (g versionCASGate) prove(ctx context.Context) (context.Context, error) {
	st := g.engine.Status()
	if !g.configurationReady(st) {
		return nil, errors.Wrap(kv.ErrVersionCASUnavailable, "membership or leadership is unsettled")
	}
	if err := g.requireCommitFence(ctx); err != nil {
		return nil, err
	}
	cfg, err := g.engine.Configuration(ctx)
	if err != nil {
		return nil, errors.Join(kv.ErrVersionCASUnavailable, err)
	}
	probes, cancel := context.WithTimeout(ctx, versionCASProbeTimeout)
	defer cancel()
	sessions, err := g.checkConfiguration(probes, cfg, st.Term, st.ConfigurationIndex)
	if err != nil {
		return nil, err
	}
	proof := raftengine.VersionCASProof{Term: st.Term, ConfigurationIndex: st.ConfigurationIndex, PeerSessions: sessions}
	if !proof.PeerSessionsCurrent() {
		return nil, errors.Wrap(kv.ErrVersionCASUnavailable, "replica capability session expired")
	}
	return raftengine.WithVersionCASProof(ctx, proof), nil
}

func (g versionCASGate) configurationReady(st raftengine.Status) bool {
	return st.State == raftengine.StateLeader && st.Leader.ID == g.localID && st.Term != 0 &&
		st.ConfigurationIndex != 0 && !st.PendingConfChange && g.stableConfiguration(st.ConfigurationIndex)
}

func (g versionCASGate) checkConfiguration(ctx context.Context, cfg raftengine.Configuration, term, index uint64) ([]<-chan struct{}, error) {
	probes, ctx := errgroup.WithContext(ctx)
	sessions := make([]<-chan struct{}, len(cfg.Servers))
	localVoter := false
	for i, peer := range cfg.Servers {
		if peer.ID == g.localID && peer.Suffrage == etcdraftengine.SuffrageVoter && peer.Address != "" {
			localVoter = true
			continue
		}
		probes.Go(func() error {
			session, err := g.checkPeer(ctx, peer, term, index)
			sessions[i] = session
			return err
		})
	}
	err := probes.Wait()
	if !localVoter || err != nil {
		return nil, errors.Wrap(errors.Join(kv.ErrVersionCASUnavailable, err), "replica capability check failed")
	}
	return sessions, nil
}

func versionCASPeerCheck(rt *clusterbootstrap.GroupRuntime) func(context.Context, raftengine.Server, uint64, uint64) (<-chan struct{}, error) {
	return func(ctx context.Context, peer raftengine.Server, term, index uint64) (<-chan struct{}, error) {
		status, session, err := rt.BootstrapNetwork.Control.ProbeVersionCASStatus(ctx, rt.Spec.ID, peer.Address, etcdraftengine.DeriveNodeID(peer.ID))
		if err != nil {
			return nil, errors.Wrapf(err, "check replica %s", peer.ID)
		}
		if !status.GetSupportsFixedGroupCas() || status.GetPendingConfChange() ||
			status.GetConfigurationIndex() != index || status.GetTerm() != term {
			return nil, errors.Newf("replica %s lacks version CAS capability at term %d and configuration %d", peer.ID, term, index)
		}
		if !status.GetSupportsScopedCas() && !legacyCASPeerAllowed(ctx, rt.Store) {
			return nil, errors.Newf("replica %s lacks scoped CAS capability", peer.ID)
		}
		return session, nil
	}
}

func legacyCASPeerAllowed(ctx context.Context, st store.MVCCStore) bool {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return false
	}
	_, _, err := store.ReadRoutePolicy(ctx, metadata)
	return errors.Is(err, store.ErrKeyNotFound)
}
