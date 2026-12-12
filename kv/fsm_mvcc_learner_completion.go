package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeMVCCLearnerCompletion = 0x61

var mvccLearnerCompletionsKey = []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-completed/v1")
var ErrMVCCLearnerCompletion = errors.New("invalid MVCC learner snapshot completion")

type MVCCLearnerCompletionAuthorizer func(context.Context, raftengine.LearnerSnapshotCompletion) error

func WithMVCCLearnerCompletionAuthorizer(authorize MVCCLearnerCompletionAuthorizer) FSMOption {
	return func(f *kvFSM) { f.mvccLearnerAuthorizer = authorize }
}

func MVCCLearnerCompletionSigningBytes(completion raftengine.LearnerSnapshotCompletion) ([]byte, error) {
	completion.Signature = nil
	body, err := json.Marshal(completion)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return append([]byte("elastickv/mvcc/learner-durable-install/v1\x00"), body...), nil
}

func MarshalMVCCLearnerCompletion(completion raftengine.LearnerSnapshotCompletion) ([]byte, error) {
	body, err := json.Marshal(completion)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) >= maxMarshaledCommandSize {
		return nil, errors.WithStack(ErrMVCCLearnerCompletion)
	}
	return prependByte(raftEncodeMVCCLearnerCompletion, body), nil
}

func DecodeMVCCLearnerCompletion(data []byte) (proof raftengine.LearnerSnapshotCompletion, matched bool, err error) {
	if len(data) == 0 || data[0] != raftEncodeMVCCLearnerCompletion {
		return proof, false, nil
	}
	if len(data) > maxMarshaledCommandSize {
		return proof, true, errors.WithStack(ErrMVCCLearnerCompletion)
	}
	if err := json.Unmarshal(data[1:], &proof); err != nil {
		return proof, true, errors.Join(ErrMVCCLearnerCompletion, err)
	}
	canonical, err := MarshalMVCCLearnerCompletion(proof)
	if err != nil || !bytes.Equal(data, canonical) {
		return proof, true, errors.Join(ErrMVCCLearnerCompletion, err)
	}
	return proof, true, nil
}

func (f *kvFSM) VerifyMVCCLearnerCompletion(ctx context.Context, proof raftengine.LearnerSnapshotCompletion) error {
	if f.mvccLearnerAuthorizer == nil || proof.Request.Group != f.shardGroupID || proof.Index < proof.Request.Minimum ||
		proof.Term == 0 || proof.FSMGeneration == [16]byte{} {
		return errors.WithStack(ErrMVCCLearnerCompletion)
	}
	if err := f.mvccLearnerAuthorizer(ctx, proof); err != nil {
		return errors.Join(ErrMVCCLearnerCompletion, err)
	}
	return nil
}

// PreflightMVCCLearnerCompletion rejects replay and unrelated signed installs
// before they can consume quorum WAL bandwidth. Apply still repeats every
// check against the state at the committed log position.
func (f *kvFSM) PreflightMVCCLearnerCompletion(ctx context.Context, proof raftengine.LearnerSnapshotCompletion) error {
	if err := f.VerifyMVCCLearnerCompletion(ctx, proof); err != nil {
		return err
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	reader, ok := f.store.(raftengine.AppliedIndexReader)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	applied, present, err := reader.LastAppliedIndex()
	if err != nil || !present || proof.Index > applied {
		return errors.Join(ErrMVCCLearnerCompletion, err)
	}
	return f.preflightMVCCLearnerCompletionState(ctx, metadata, proof)
}

func (f *kvFSM) preflightMVCCLearnerCompletionState(ctx context.Context, metadata store.RaftControlMetadataStore,
	proof raftengine.LearnerSnapshotCompletion,
) error {
	completed, err := f.readMVCCLearnerCompletions(ctx, metadata)
	if err != nil {
		return err
	}
	for _, previous := range completed {
		if previous.Request.Peer == proof.Request.Peer {
			return errors.WithStack(ErrMVCCLearnerCompletion)
		}
	}
	requests, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(requests, proof.Request) {
		return errors.WithStack(ErrMVCCLearnerCompletion)
	}
	return nil
}

func (f *kvFSM) applyMVCCLearnerCompletion(ctx context.Context, raw []byte) any {
	proof, matched, err := DecodeMVCCLearnerCompletion(raw)
	if err != nil || !matched || proof.Index >= f.pendingApplyIdx {
		return errors.Join(ErrMVCCLearnerCompletion, err)
	}
	if err := f.VerifyMVCCLearnerCompletion(ctx, proof); err != nil {
		return err
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	applier, indexed := f.store.(store.RaftEntryApplier)
	if !ok || !indexed {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	if err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		return f.stageMVCCLearnerCompletion(ctx, metadata, proof)
	}); err != nil {
		if errors.Is(err, ErrMVCCLearnerCompletion) {
			return errors.WithStack(err)
		}
		return haltErr(errors.Wrap(err, "persist learner snapshot completion"))
	}
	return proof.Request
}

func (f *kvFSM) stageMVCCLearnerCompletion(ctx context.Context, metadata store.RaftControlMetadataStore,
	proof raftengine.LearnerSnapshotCompletion,
) error {
	completed, err := f.readMVCCLearnerCompletions(ctx, metadata)
	if err != nil {
		return err
	}
	for _, previous := range completed {
		if previous.Request.Peer != proof.Request.Peer {
			continue
		}
		if sameMVCCLearnerInstall(previous, proof) {
			return nil
		}
		return errors.WithStack(ErrMVCCLearnerCompletion)
	}
	requests, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return err
	}
	current := slices.Index(requests, proof.Request)
	if current == -1 {
		return errors.WithStack(ErrMVCCLearnerCompletion)
	}
	if err := stageMVCCLearnerCompletions(ctx, metadata, append(completed, proof)); err != nil {
		return err
	}
	return stageMVCCLearnerRequests(ctx, metadata, slices.Delete(requests, current, current+1))
}

func sameMVCCLearnerInstall(a, b raftengine.LearnerSnapshotCompletion) bool {
	return a.Request == b.Request && a.Index == b.Index && a.Term == b.Term && a.FSMGeneration == b.FSMGeneration
}

func (f *kvFSM) readMVCCLearnerCompletions(ctx context.Context, metadata store.RaftControlMetadataStore) ([]raftengine.LearnerSnapshotCompletion, error) {
	body, err := metadata.ReadRaftControlMetadata(ctx, mvccLearnerCompletionsKey)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var completions []raftengine.LearnerSnapshotCompletion
	err = json.Unmarshal(body, &completions)
	return completions, errors.WithStack(err)
}

func stageMVCCLearnerCompletions(ctx context.Context, metadata store.RaftControlMetadataStore,
	completions []raftengine.LearnerSnapshotCompletion,
) error {
	if len(completions) == 0 {
		return errors.WithStack(metadata.DeleteRaftControlMetadata(ctx, mvccLearnerCompletionsKey))
	}
	body, err := json.Marshal(completions)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, mvccLearnerCompletionsKey, body))
}
