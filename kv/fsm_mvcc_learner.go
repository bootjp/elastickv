package kv

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
	"strconv"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// Resolve the current store on each call. Pending snapshot queries can
// tolerate missing metadata, while receipt and apply paths require it.
func (f *kvFSM) learnerMetadata() (store.RaftControlMetadataStore, bool) {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	return metadata, ok
}

type learnerApplyStore interface {
	store.RaftControlMetadataStore
	store.RaftEntryApplier
}

func (f *kvFSM) learnerApplyStore() (learnerApplyStore, bool) {
	st, ok := f.store.(learnerApplyStore)
	return st, ok
}

var mvccLearnerRequestsKey = []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-bootstrap/v1")

func mvccLearnerAddIdentityKey(peer uint64) []byte {
	return []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-add-identity/v1/" + strconv.FormatUint(peer, 10))
}

func mvccLearnerPromotionIdentityKey(peer uint64) []byte {
	return []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-promotion-identity/v1/" + strconv.FormatUint(peer, 10))
}

func mvccLearnerPromotionReceiptKey(peer uint64) []byte {
	return []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-promotion/v1/" + strconv.FormatUint(peer, 10))
}

func (f *kvFSM) MVCCLearnerPromotionReceipt(ctx context.Context, peer uint64) (raftengine.MVCCLearnerPromotionReceipt, bool, error) {
	var receipt raftengine.MVCCLearnerPromotionReceipt
	metadata, ok := f.learnerMetadata()
	if !ok {
		return receipt, false, errors.WithStack(store.ErrNotSupported)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, mvccLearnerPromotionReceiptKey(peer))
	if errors.Is(err, store.ErrKeyNotFound) {
		return receipt, false, nil
	}
	if err != nil {
		return receipt, false, errors.WithStack(err)
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return receipt, false, errors.WithStack(err)
	}
	return receipt, true, nil
}

func (f *kvFSM) stageMVCCLearnerPromotion(ctx context.Context, index uint64, transition raftengine.MVCCLearnerPromotionTransition) error {
	if f.pendingApplyIdentity.Index != index {
		return errors.New("missing committed MVCC learner promotion entry identity")
	}
	requests, err := f.MVCCPeerParticipations(ctx)
	if err != nil {
		return err
	}
	participants := make(map[uint64][32]byte, len(requests))
	added := make(map[uint64]uint64, len(requests))
	for _, request := range requests {
		participants[request.Peer] = request.Participation
		added[request.Peer] = request.AddedIndex
	}
	participation := participants[transition.Peer]
	if participation == [32]byte{} {
		return nil
	}
	add, found, err := f.MVCCLearnerAddIdentity(ctx, transition.Peer)
	if err != nil {
		return err
	}
	if !found {
		// Old snapshots preserve enrollment but not the physical add entry.
		// The transport certifies this only under a pre-upgrade cutover.
		add = raftengine.AppliedEntryIdentity{Index: added[transition.Peer]}
	}
	voters := make(map[uint64][32]byte, len(transition.PredecessorVoters))
	for _, id := range transition.PredecessorVoters {
		voters[id] = participants[id]
	}
	receipt := raftengine.MVCCLearnerPromotionReceipt{MVCCLearnerPromotionTransition: transition,
		Add: add, Promotion: f.pendingApplyIdentity, Participation: participation, Voters: voters}
	body, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	metadata, ok := f.learnerMetadata()
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return f.stageMVCCPromotionEvidence(ctx, metadata, transition.Peer, body)
}

func (f *kvFSM) stageMVCCPromotionEvidence(ctx context.Context, metadata store.RaftControlMetadataStore, peer uint64, body []byte) error {
	if err := metadata.StageRaftControlMetadata(ctx, mvccLearnerPromotionReceiptKey(peer), body); err != nil {
		return errors.WithStack(err)
	}
	return f.stageMVCCLearnerIdentity(ctx, metadata, mvccLearnerPromotionIdentityKey(peer))
}

// MVCCLearnerAddIdentity returns the exact committed add entry retained in
// the Raft control snapshot tail. A promotion must not infer it from an index.
func (f *kvFSM) MVCCLearnerAddIdentity(ctx context.Context, peer uint64) (raftengine.AppliedEntryIdentity, bool, error) {
	return f.readMVCCLearnerIdentity(ctx, peer, mvccLearnerAddIdentityKey)
}

func (f *kvFSM) MVCCLearnerPromotionIdentity(ctx context.Context, peer uint64) (raftengine.AppliedEntryIdentity, bool, error) {
	return f.readMVCCLearnerIdentity(ctx, peer, mvccLearnerPromotionIdentityKey)
}

func (f *kvFSM) readMVCCLearnerIdentity(ctx context.Context, peer uint64, key func(uint64) []byte) (raftengine.AppliedEntryIdentity, bool, error) {
	metadata, ok := f.learnerMetadata()
	if !ok || peer == 0 {
		return raftengine.AppliedEntryIdentity{}, false, errors.WithStack(store.ErrNotSupported)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key(peer))
	if errors.Is(err, store.ErrKeyNotFound) {
		return raftengine.AppliedEntryIdentity{}, false, nil
	}
	if err != nil {
		return raftengine.AppliedEntryIdentity{}, false, errors.WithStack(err)
	}
	var identity raftengine.AppliedEntryIdentity
	if err := json.Unmarshal(raw, &identity); err != nil {
		return identity, false, errors.WithStack(err)
	}
	if identity.Index == 0 || identity.Term == 0 || identity.Digest == [sha256.Size]byte{} {
		return identity, false, errors.New("invalid persisted MVCC learner configuration identity")
	}
	return identity, true, nil
}

func (f *kvFSM) PendingLearnerSnapshots(ctx context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	metadata, ok := f.learnerMetadata()
	if !ok {
		return nil, nil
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
	metadata, ok := f.learnerMetadata()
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
	metadata, ok := f.learnerMetadata()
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
	participations := slices.Clone(previous)
	for _, completion := range completed {
		if !slices.Contains(participations, completion.Request) {
			participations = append(participations, completion.Request)
		}
	}
	if err := stageRemovedLearnerIdentities(ctx, metadata, members, participations); err != nil {
		return err
	}
	return f.stageCurrentLearnerRequests(ctx, metadata, activation, index, members, learners, previous, completed)
}

func (f *kvFSM) stageCurrentLearnerRequests(ctx context.Context, metadata store.RaftControlMetadataStore, activation store.MVCCActivation,
	index uint64, members, learners []uint64, previous []raftengine.LearnerSnapshotRequest, completed []raftengine.LearnerSnapshotCompletion,
) error {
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
	if err := stageMVCCLearnerRequests(ctx, metadata, requests); err != nil {
		return err
	}
	return f.stageNewLearnerIdentities(ctx, metadata, index, requests)
}

func (f *kvFSM) stageNewLearnerIdentities(ctx context.Context, metadata store.RaftControlMetadataStore, index uint64,
	requests []raftengine.LearnerSnapshotRequest,
) error {
	for _, request := range requests {
		if request.AddedIndex != index || f.pendingApplyIdentity.Index != index {
			continue
		}
		if err := deleteMVCCLearnerIdentities(ctx, metadata, request.Peer); err != nil {
			return err
		}
		if err := f.stageMVCCLearnerIdentity(ctx, metadata, mvccLearnerAddIdentityKey(request.Peer)); err != nil {
			return err
		}
	}
	return nil
}

func stageRemovedLearnerIdentities(ctx context.Context, metadata store.RaftControlMetadataStore,
	members []uint64, participations []raftengine.LearnerSnapshotRequest,
) error {
	for _, request := range participations {
		if !slices.Contains(members, request.Peer) {
			if err := deleteMVCCLearnerIdentities(ctx, metadata, request.Peer); err != nil {
				return err
			}
		}
	}
	return nil
}

func deleteMVCCLearnerIdentities(ctx context.Context, metadata store.RaftControlMetadataStore, peer uint64) error {
	for _, key := range [][]byte{mvccLearnerAddIdentityKey(peer), mvccLearnerPromotionIdentityKey(peer), mvccLearnerPromotionReceiptKey(peer)} {
		if err := metadata.DeleteRaftControlMetadata(ctx, key); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func (f *kvFSM) stageMVCCLearnerIdentity(ctx context.Context, metadata store.RaftControlMetadataStore, key []byte) error {
	body, err := json.Marshal(f.pendingApplyIdentity)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, key, body))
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
