package kv

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var mvccLearnerRequestsKey = []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-bootstrap/v1")

// ValidateMigrationReaderFloor checks the selected FSM or current entry view.
// A protected policy may already exist before migration identity activation.
func ValidateMigrationReaderFloor(ctx context.Context, st store.MVCCStore, id raftbootstrap.Identity) error {
	if _, err := migrationVersionIdentityVersion(ctx, st); err != nil {
		return err
	}
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok || id.Cluster == (raftbootstrap.UUID{}) {
		return nil
	}
	key, err := BootstrapPolicyMetadataKey(id)
	if err != nil {
		return err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	policy, err := store.ParseMigrationReaderPolicy(raw)
	if err != nil {
		return errors.WithStack(err)
	}
	if policy.Identity != id {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func (f *kvFSM) PendingLearnerSnapshots(ctx context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return nil, nil
	}
	if err := ValidateMigrationReaderFloor(ctx, f.store, f.raftBootstrapIdentity); err != nil {
		return nil, err
	}
	encoded, err := metadata.ReadRaftControlMetadata(ctx, mvccLearnerRequestsKey)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var requests []raftengine.LearnerSnapshotRequest
	if err := json.Unmarshal(encoded, &requests); err != nil {
		return nil, errors.WithStack(err)
	}
	return requests, nil
}

func (f *kvFSM) MVCCPeerParticipations(ctx context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	pending, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return nil, err
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return pending, nil
	}
	completed, err := f.readMVCCLearnerCompletions(ctx, metadata)
	if err != nil {
		return nil, err
	}
	for _, entry := range completed {
		if !slices.Contains(pending, entry.Request) {
			pending = append(pending, entry.Request)
		}
	}
	return pending, nil
}

func (f *kvFSM) stageLearnerSnapshotRequests(ctx context.Context, index uint64, members, learners []uint64) error {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	activations, active := f.store.(store.MVCCActivationStore)
	if !ok || !active {
		return errors.WithStack(store.ErrNotSupported)
	}
	activation, present, err := activations.ReadMVCCActivation(ctx)
	if err != nil || !present {
		return errors.WithStack(err)
	}
	previous, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return err
	}
	completed, err := f.readMVCCLearnerCompletions(ctx, metadata)
	if err != nil {
		return err
	}
	completed = slices.DeleteFunc(completed, func(completion raftengine.LearnerSnapshotCompletion) bool {
		return !slices.Contains(members, completion.Request.Peer)
	})
	if err := stageMVCCLearnerCompletions(ctx, metadata, completed); err != nil {
		return err
	}
	learners = slices.DeleteFunc(slices.Clone(learners), func(peer uint64) bool {
		return slices.ContainsFunc(completed, func(completion raftengine.LearnerSnapshotCompletion) bool {
			return completion.Request.Peer == peer
		})
	})
	// Keep an existing participation for as long as its member remains in
	// the configuration, including a promotion that races with completion.
	for _, request := range previous {
		if slices.Contains(members, request.Peer) {
			learners = append(learners, request.Peer)
		}
	}
	requests := learnerSnapshotRequestsForConfiguration(activation, index, learners, previous)
	return stageMVCCLearnerRequests(ctx, metadata, requests)
}

func stageMVCCLearnerRequests(ctx context.Context, metadata store.RaftControlMetadataStore, requests []raftengine.LearnerSnapshotRequest) error {
	body, err := json.Marshal(requests)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, mvccLearnerRequestsKey, body))
}

func learnerSnapshotRequestsForConfiguration(activation store.MVCCActivation, index uint64, learners []uint64,
	previous []raftengine.LearnerSnapshotRequest,
) []raftengine.LearnerSnapshotRequest {
	if index <= activation.Index {
		return previous
	}
	existing := make(map[uint64]raftengine.LearnerSnapshotRequest, len(previous))
	for _, request := range previous {
		existing[request.Peer] = request
	}
	learners = slices.Clone(learners)
	slices.Sort(learners)
	requests := make([]raftengine.LearnerSnapshotRequest, 0, len(learners))
	for _, peer := range slices.Compact(learners) {
		if request, ok := existing[peer]; ok {
			requests = append(requests, request)
			continue
		}
		identity := append([]byte("elastickv/mvcc/learner-participation/v1\x00"), activation.Lineage[:]...)
		identity = binary.BigEndian.AppendUint64(identity, activation.Group)
		identity = binary.BigEndian.AppendUint64(identity, peer)
		identity = binary.BigEndian.AppendUint64(identity, index)
		requests = append(requests, raftengine.LearnerSnapshotRequest{
			Group: activation.Group, Peer: peer, AddedIndex: index, Minimum: max(activation.Index, index),
			Lineage: activation.Lineage, Participation: sha256.Sum256(identity),
		})
	}
	return requests
}
