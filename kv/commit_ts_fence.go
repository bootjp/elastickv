package kv

import (
	"context"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// raftEncodeCommitTSFenceActivation turns on the raw and PREPARE apply-order
// fence for the group whose log carries it (the serializable isolation audit).
// The original empty payload enables the original fence. An explicit version
// enables prefix deletion fencing as well. The state is a function of the applied
// log and every replica of the group reaches the same verdict on every later
// raw entry and PREPARE. A per-node switch could not give that: replicas
// with different settings would accept and reject the same entry.
//
// 0x2f (field 5, wire type 7) is an invalid protobuf prefix, so it cannot be
// mistaken for a legacy bare Request (whose first byte is often 0x18, field 3
// "ts" as a varint) or a RaftCommand. 0x1f belongs to guarded bootstrap.
const (
	raftEncodeCommitTSFenceActivation byte   = 0x2f
	originalCommitTSFenceVersion      uint32 = 1
	prefixCommitTSFenceVersion        uint32 = 2
)

var commitTSFenceEnabledKey = []byte(txnMetaPrefix + "commit_ts_fence/enabled")

var ErrInvalidCommitTSFenceActivation = errors.New("invalid commit-ts fence activation")

// EncodeCommitTSFenceActivation returns the Raft payload that turns the raw
// and PREPARE apply-order fence on for a group.
func EncodeCommitTSFenceActivation() []byte {
	return []byte{raftEncodeCommitTSFenceActivation}
}

// EncodePrefixCommitTSFenceActivation adds prefix deletion to the applied
// timestamp fence. All replicas must understand the version before proposal.
func EncodePrefixCommitTSFenceActivation() []byte {
	return []byte{raftEncodeCommitTSFenceActivation, byte(prefixCommitTSFenceVersion)}
}

// CommitTSFenceEnabled reports whether st has applied the fence activation.
func CommitTSFenceEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	version, err := readCommitTSFenceVersion(ctx, st)
	return version >= originalCommitTSFenceVersion, err
}

// PrefixCommitTSFenceEnabled reports whether the replicated upgrade applied.
func PrefixCommitTSFenceEnabled(ctx context.Context, st store.MVCCStore) (bool, error) {
	version, err := readCommitTSFenceVersion(ctx, st)
	return version >= prefixCommitTSFenceVersion, err
}

func readCommitTSFenceVersion(ctx context.Context, st store.MVCCStore) (uint32, error) {
	if st == nil {
		return 0, nil
	}
	key := commitTSFenceEnabledKey
	value, err := st.GetAt(store.WithInternalControlRead(ctx, key), key, ^uint64(0))
	if errors.Is(err, store.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(value) != 1 || (uint32(value[0]) != originalCommitTSFenceVersion && uint32(value[0]) != prefixCommitTSFenceVersion) {
		return 0, errors.Wrap(ErrInvalidCommitTSFenceActivation, "invalid marker value")
	}
	return uint32(value[0]), nil
}

func (f *kvFSM) reloadCommitTSFence(ctx context.Context) error {
	version, err := readCommitTSFenceVersion(ctx, f.store)
	if err != nil {
		return err
	}
	f.commitTSFenceVersion.Store(version)
	return nil
}

func (f *kvFSM) hasCommitTSFence() bool {
	return f.commitTSFenceVersion.Load() >= originalCommitTSFenceVersion
}

// applyCommitTSFenceActivation persists the marker and the Raft index at the
// current watermark. A repeated activation cannot downgrade the fence.
func (f *kvFSM) applyCommitTSFenceActivation(ctx context.Context, body []byte) any {
	version := originalCommitTSFenceVersion
	switch {
	case len(body) == 0:
	case len(body) == 1 && uint32(body[0]) == prefixCommitTSFenceVersion:
		version = prefixCommitTSFenceVersion
	default:
		return errors.Wrapf(ErrInvalidCommitTSFenceActivation, "unsupported activation payload (%d bytes)", len(body))
	}
	if version <= f.commitTSFenceVersion.Load() {
		return nil
	}
	stamp := max(uint64(1), f.store.LastCommitTS())
	muts := []*store.KVPairMutation{{Op: store.OpTypePut, Key: commitTSFenceEnabledKey, Value: []byte{byte(version)}}}
	if err := f.store.ApplyMutationsRaftAt(ctx, muts, nil, stamp, stamp, f.pendingApplyIdx); err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "kv/fsm: persist commit-ts fence activation"))
	}
	f.commitTSFenceVersion.Store(version)
	return nil
}

// checkPrepareCommitTSFence rejects a PREPARE whose settled commit timestamp
// is at or below the group's watermark, once the fence is active. A reader
// that finished before this PREPARE read at a snapshot no higher than that
// watermark; a reader after it meets the PREPARE's locks. Either way the
// COMMIT cannot land below a snapshot that was already read, which is why
// the COMMIT itself is not fenced. A transaction without a settled commit
// timestamp, or a PREPARE that writes nothing, is not checked.
func (f *kvFSM) checkPrepareCommitTSFence(meta TxnMeta, storeMuts []*store.KVPairMutation) error {
	commitTS := prepareRouteFloorTimestamp(meta, 0)
	if !f.hasCommitTSFence() || commitTS == 0 {
		return nil
	}
	if commitTS > f.store.LastCommitTS() {
		return nil
	}
	for _, mut := range storeMuts {
		if mut != nil && len(mut.Key) > 0 {
			return errors.WithStack(store.NewWriteConflictError(mut.Key))
		}
	}
	return nil
}

type prefixDeleteBatchWatermarkKey struct{}

// Raw batches fence every prefix delete against the same pre-entry watermark,
// including when the store does not stage the requests atomically.
func (f *kvFSM) prefixDeleteWriteWatermark(ctx context.Context) uint64 {
	if watermark, ok := ctx.Value(prefixDeleteBatchWatermarkKey{}).(uint64); ok {
		return watermark
	}
	return f.store.LastCommitTS()
}

// applyRawMutations applies a raw entry's mutations, fenced once the
// activation has applied. Raw requests commit against the latest state, so
// commitTS is both the validation snapshot and the commit timestamp.
func (f *kvFSM) applyRawMutations(ctx context.Context, muts []*store.KVPairMutation, commitTS uint64) error {
	if f.hasCommitTSFence() {
		return errors.WithStack(f.store.ApplyMutationsRaftAtFenced(ctx, muts, nil, commitTS, commitTS, f.pendingApplyIdx))
	}
	return errors.WithStack(f.store.ApplyMutationsRaftAt(ctx, muts, nil, commitTS, commitTS, f.pendingApplyIdx))
}
