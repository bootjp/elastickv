package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// CanReuseAuthenticatedInlineBase verifies the migrated FSM's activation
// before the owner recovers the header of its older inline snapshot.
func (f *kvFSM) CanReuseAuthenticatedInlineBase(entry raftengine.AppliedEntryIdentity, commit uint64) (bool, error) {
	if f.mvccStartupVerifier == nil || !requiresMVCCStartupVerification(f.store) {
		return false, nil
	}
	have, present, err := f.LastAppliedIndex()
	if err != nil || !present || have < entry.Index || have > commit {
		return false, errors.Join(errors.New("migrated FSM cannot reuse its authenticated inline base"), err)
	}
	activation, err := f.MVCCLearnerActivation(context.Background())
	if err != nil || activation != entry {
		return false, errors.Join(errors.New("migrated FSM activation differs from the inline snapshot's authenticated WAL"), err)
	}
	return true, nil
}

// CheckRaftMVCCStartupReplay validates the independent publication record
// against the authenticated WAL before snapshot selection can modify the FSM.
func (f *kvFSM) CheckRaftMVCCStartupReplay(ctx context.Context, group uint64, lineage [16]byte,
	activation raftengine.AppliedEntryIdentity, commit uint64, wal [32]byte,
) error {
	backend, ok := f.store.(interface {
		CheckMVCCStartupReplay(context.Context, store.MVCCStartupCut) error
	})
	if !ok {
		return nil
	}
	return errors.WithStack(backend.CheckMVCCStartupReplay(ctx, store.MVCCStartupCut{
		Activation: store.MVCCActivation{Group: group, Lineage: lineage, Index: activation.Index,
			Term: activation.Term, EntryDigest: activation.Digest},
		Commit: commit, WALDigest: wal,
	}))
}
