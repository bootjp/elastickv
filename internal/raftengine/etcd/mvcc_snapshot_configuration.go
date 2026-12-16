package etcd

import (
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

type receivedSnapshotConfiguration struct {
	Index uint64
	State *raftpb.ConfState
	Peers []Peer
}

func (c receivedSnapshotConfiguration) validate(base, commit uint64) error {
	if c.Index <= base || c.Index > commit || c.State == nil || len(c.State.Voters) == 0 {
		return errors.New("received FSM configuration is outside the selected snapshot generation")
	}
	return validateConfState(*c.State, c.Peers)
}

type receivedSnapshotChanges map[uint64]*receivedSnapshotConfiguration

func (changes receivedSnapshotChanges) final() *receivedSnapshotConfiguration {
	var result *receivedSnapshotConfiguration
	for index, config := range changes {
		if result == nil || index > result.Index {
			result = config
		}
	}
	return result
}

func projectReceivedSnapshotConfiguration(rd etcdraft.Ready, inventory map[uint64]Peer) (receivedSnapshotChanges, error) {
	base, commit := snapshotIndex(rd.Snapshot), rd.GetCommit()
	if err := validateWALReplayBoundary(base, commit, rd.Entries); err != nil {
		return nil, err
	}
	if commit == base {
		return nil, nil
	}
	if rd.Snapshot.GetMetadata().GetConfState() == nil {
		return nil, errors.New("received snapshot lacks a configuration")
	}
	p := tracker.MakeProgressTracker(defaultMaxInflightMsg, 0)
	last := rd.Entries[len(rd.Entries)-1].GetIndex()
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: last}, rd.Snapshot.GetMetadata().GetConfState())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	return projectReceivedConfigurationTail(p, last, clonePeerMap(inventory), receivedCommittedTail(rd))
}

func projectReceivedConfigurationTail(p tracker.ProgressTracker, last uint64, peers map[uint64]Peer, entries []*raftpb.Entry) (receivedSnapshotChanges, error) {
	changes := make(receivedSnapshotChanges)
	for _, entry := range entries {
		change, err := baselineConfChange(entry)
		if err != nil {
			return nil, err
		}
		if change == nil {
			continue
		}
		if err := baselineApplyConfChange(&p, change, last); err != nil {
			return nil, err
		}
		if err := projectReceivedConfigurationPeers(peers, change); err != nil {
			return nil, err
		}
		state := p.ConfState()
		inventory, err := snapshotPeerInventory(peers, state)
		if err != nil {
			return nil, err
		}
		changes[entry.GetIndex()] = &receivedSnapshotConfiguration{Index: entry.GetIndex(), State: state, Peers: inventory}
	}
	return changes, nil
}

func projectReceivedConfigurationPeers(peers map[uint64]Peer, change *raftpb.ConfChangeV2) error {
	for _, single := range change.Changes {
		if single.GetType() == raftpb.ConfChangeAddLearnerNode && raftbootstrap.IsMembershipChangeContext(change.GetContext()) {
			protected, err := raftbootstrap.ParseMembershipChangeContext(change.GetContext())
			if err != nil || !validProtectedLearnerChange(protected, single.GetNodeId()) {
				return errors.Join(raftengine.ErrNativeAdmissionDenied, err)
			}
			peers[single.GetNodeId()] = Peer{ID: protected.PeerID, NodeID: single.GetNodeId(), Address: protected.Candidate.Address}
			continue
		}
		applyConfigPeerChangeToMap(peers, single.GetType(), single.GetNodeId(), change.GetContext())
	}
	return nil
}

func (e *Engine) recordPipelineReceivedConfiguration(config *receivedSnapshotConfiguration) error {
	p := e.storagePipeline
	permit, err := p.configurationHistoryBudget.tryAcquire(pipelineConfigurationBytes(config.State))
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, "received snapshot configuration suffix")
	}
	if err := e.recordSnapshotConfiguration(configApplyPlan{index: config.Index, confState: *config.State, peers: config.Peers}); err != nil {
		permit.Release()
		return err
	}
	p.configurationHistory = append(p.configurationHistory, pipelineConfigurationRetention{index: config.Index, permit: permit})
	return nil
}

func (e *Engine) publishReceivedConfiguration(config *receivedSnapshotConfiguration) error {
	if config == nil {
		return nil
	}
	state := *config.State
	e.refreshVoterCache(state)
	next := makeSnapshotPeerMap(config.Peers)
	for id := range clonePeerMap(e.peers) {
		if _, ok := next[id]; !ok {
			e.removePeer(id)
		}
	}
	for _, peer := range config.Peers {
		e.upsertPeer(peer)
	}
	e.setConfigurationFromConfState(state, config.Index)
	e.nativeConfigurationIndex = config.Index
	e.alarmIfJoinedAsVoter(state)
	if e.storagePipeline == nil {
		if err := e.recordSnapshotConfiguration(configApplyPlan{index: config.Index, confState: state}); err != nil {
			return err
		}
	}
	return persistReceivedConfiguration(e.dataDir, config, &e.persistedPeersIndex)
}

func makeSnapshotPeerMap(peers []Peer) map[uint64]Peer {
	m := make(map[uint64]Peer, len(peers))
	for _, peer := range peers {
		m[peer.NodeID] = peer
	}
	return m
}

func persistReceivedConfiguration(dir string, config *receivedSnapshotConfiguration, persisted *uint64) error {
	if config == nil || *persisted >= config.Index {
		return nil
	}
	if err := writeCurrentPersistedPeers(dir, config.Index, config.Peers); err != nil {
		return err
	}
	*persisted = config.Index
	return nil
}

// The snapshot and WAL exchange can win before the separate live peers file
// is written. Recover addresses and suffrage from the selected generation.
func authenticatedReceivedConfiguration(j *mvccWALJournal, snapshot *raftpb.Snapshot) (
	config *receivedSnapshotConfiguration, peers []Peer, commit uint64, err error,
) {
	if j == nil || j.received == nil || j.received.Next.Boundary.SnapshotIndex != snapshotIndex(snapshot) {
		return nil, nil, 0, nil
	}
	selected := j.received
	if len(selected.SnapshotPeers) != 0 {
		if err := validateConfState(confStateValue(snapshot.GetMetadata().GetConfState()), selected.SnapshotPeers); err != nil {
			return nil, nil, 0, errors.Wrap(err, "verify authenticated received snapshot peers")
		}
	}
	return selected.Configuration, selected.SnapshotPeers, selected.Next.Boundary.Commit, nil
}

type snapshotConfigurationStorage struct {
	etcdraft.Storage
	configuration *raftpb.ConfState
}

func (s snapshotConfigurationStorage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hardState, _, err := s.Storage.InitialState()
	return hardState, proto.CloneOf(s.configuration), errors.WithStack(err)
}
