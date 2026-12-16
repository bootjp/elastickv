package etcd

import (
	"math"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// An unprotected FSM may have applied a committed configuration after its
// selected snapshot. Reconstruct that configuration from the synchronized WAL
// before comparing membership. A data index alone cannot stand in for the
// configuration entry.
func recoverableNamespaceSnapshot(prepared preparedOpenState, fsm StateMachine, snapshot *raftpb.Snapshot) (raftpb.Snapshot, error) {
	if snapshot == nil {
		return raftpb.Snapshot{}, errors.New("missing namespace snapshot")
	}
	aware, ok := fsm.(raftengine.AppliedConfigurationAware)
	if !ok || aware.AppliedConfigurationIndex() <= snapshot.GetMetadata().GetIndex() ||
		prepared.cfg.RecoveredAdmission != nil {
		return *snapshot, nil
	}
	index := aware.AppliedConfigurationIndex()
	if index > prepared.disk.EffectiveApplied {
		return raftpb.Snapshot{}, errors.New("FSM configuration exceeds recovered applied index")
	}
	state, err := committedNamespaceConfiguration(prepared.disk, snapshot, index)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	return raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), ConfState: state}}, nil
}

func committedNamespaceConfiguration(disk *diskState, snapshot *raftpb.Snapshot, target uint64) (*raftpb.ConfState, error) {
	entries, last, err := confirmedNamespaceEntries(disk, snapshot, target)
	if err != nil {
		return nil, err
	}
	return replayNamespaceConfiguration(snapshot.GetMetadata().GetConfState(), entries, last, target)
}

func confirmedNamespaceEntries(disk *diskState, snapshot *raftpb.Snapshot, target uint64) ([]*raftpb.Entry, uint64, error) {
	base := snapshot.GetMetadata().GetIndex()
	if target <= base || snapshot.GetMetadata().GetConfState() == nil {
		return nil, 0, errors.New("missing namespace configuration base")
	}
	hard, _, err := disk.Storage.InitialState()
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	last, err := disk.Storage.LastIndex()
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	if target > hard.GetCommit() || target > last || target == math.MaxUint64 {
		return nil, 0, errors.New("namespace configuration is not in the confirmed WAL")
	}
	entries, err := disk.Storage.Entries(base+1, target+1, math.MaxUint64)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	return entries, last, nil
}

func replayNamespaceConfiguration(base *raftpb.ConfState, entries []*raftpb.Entry, last, target uint64) (*raftpb.ConfState, error) {
	p := tracker.MakeProgressTracker(defaultMaxInflightMsg, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: last}, base)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	var configurationIndex uint64
	for _, entry := range entries {
		change, parseErr := baselineConfChange(entry)
		if parseErr != nil {
			return nil, parseErr
		}
		if change == nil {
			continue
		}
		if err := baselineApplyConfChange(&p, change, last); err != nil {
			return nil, err
		}
		configurationIndex = entry.GetIndex()
	}
	if configurationIndex != target {
		return nil, errors.New("FSM configuration index lacks a matching committed ConfChange")
	}
	return p.ConfState(), nil
}
