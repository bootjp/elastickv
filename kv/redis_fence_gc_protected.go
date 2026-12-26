package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const protectedRedisFenceGCFrame = "\xf4RGC"

type ProtectedRedisFenceGCCommand struct {
	Witness raftbootstrap.Witness
	Term    uint64
	RouteID uint64
	JobID   uint64
	Batch   store.ProtectedRedisFenceGCBatch
}

type protectedRedisFenceGCStore interface {
	redisFenceGCStore
	store.RaftControlMetadataStore
	ProtectedRedisFenceGCReceipt(context.Context, [sha256.Size]byte, uint64) (store.ProtectedRedisFenceGCReceipt, error)
	StageProtectedRedisFenceGC(context.Context, store.ProtectedRedisFenceGCBatch) (store.ProtectedRedisFenceGCReceipt, error)
}

func MarshalProtectedRedisFenceGC(c ProtectedRedisFenceGCCommand) ([]byte, error) {
	if c.Witness.Group == 0 || c.Witness.ConfigurationIndex == 0 || c.Term == 0 || c.RouteID == 0 || c.JobID == 0 ||
		len(c.Batch.Candidates) > store.MaxRedisFenceGCCandidates {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	raw, err := json.Marshal(c)
	if err != nil || len(raw) > maxRedisFenceGCWireBytes-len(protectedRedisFenceGCFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(protectedRedisFenceGCFrame), raw...), nil
}

func decodeProtectedRedisFenceGC(raw []byte) (ProtectedRedisFenceGCCommand, error) {
	var cmd ProtectedRedisFenceGCCommand
	if len(raw) > maxRedisFenceGCWireBytes || !bytes.HasPrefix(raw, []byte(protectedRedisFenceGCFrame)) {
		return cmd, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(raw[len(protectedRedisFenceGCFrame):], &cmd); err != nil {
		return cmd, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalProtectedRedisFenceGC(cmd)
	if err != nil || !bytes.Equal(raw, canonical) {
		return cmd, errors.Join(ErrInvalidRequest, err)
	}
	return cmd, nil
}

// ProtectedRedisFenceGCScope binds a retirement to a committed target route.
// A catalog refresh carrying the same immutable descriptor preserves the scope.
func ProtectedRedisFenceGCScope(identity raftbootstrap.Identity, owner store.MigrationOwnershipState,
	decision distribution.MigrationDecision,
) ([sha256.Size]byte, error) {
	if identity.Group == 0 || owner.Generation == "" || owner.MinWriteTSExclusive == 0 || owner.Staged ||
		owner.Role != store.MigrationOwner || owner.OwnerGroupID != identity.Group {
		return [sha256.Size]byte{}, errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	if err := verifyGenerationTarget(owner, decision); err != nil {
		return [sha256.Size]byte{}, errors.Wrap(errors.Mark(err, ErrRedisFenceGCUnsafe), "protected retirement authorization")
	}
	immutable := struct {
		Identity      raftbootstrap.Identity
		RouteID       uint64
		JobID         uint64
		CommitVersion uint64
		WriteFloor    uint64
		Generation    string
		Descriptor    []byte
	}{
		identity, owner.RouteID, owner.JobID, decision.CommitVersion, owner.MinWriteTSExclusive,
		owner.Generation, owner.DescriptorHash,
	}
	raw, err := json.Marshal(immutable)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

func (f *kvFSM) applyProtectedRedisFenceGC(ctx context.Context, raw []byte) any {
	c, err := decodeProtectedRedisFenceGC(raw)
	entry, exact := f.v4ParticipantApplyIdentity(raw)
	native := f.NativeGroupIdentity()
	if err != nil || !exact || entry.Term != c.Term || native.Group != c.Witness.Group || native.Cluster != c.Witness.Cluster {
		return errors.Wrap(ErrRedisFenceGCUnsafe, "protected retirement entry identity")
	}
	st, ok := f.store.(protectedRedisFenceGCStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	var receipt store.ProtectedRedisFenceGCReceipt
	err = st.ApplyRaftEntry(ctx, entry.Index, func(tx context.Context) error {
		if _, err := st.ProtectedRedisFenceGCReceipt(tx, c.Batch.Scope, c.Batch.ExpectedSequence); err != nil {
			if !errors.Is(err, store.ErrKeyNotFound) {
				return errors.WithStack(err)
			}
			if err := f.verifyProtectedRedisFenceGC(tx, st, c); err != nil {
				return err
			}
		}
		var err error
		receipt, err = st.StageProtectedRedisFenceGC(tx, c.Batch)
		return errors.WithStack(err)
	})
	return redisFenceGCApplyResult(receipt, err, "apply protected Redis fence retirement")
}

func (f *kvFSM) verifyProtectedRedisFenceGC(ctx context.Context, st protectedRedisFenceGCStore, c ProtectedRedisFenceGCCommand) error {
	policy, _, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if errors.Is(err, store.ErrMigrationOwnership) {
		return errors.Wrap(errors.Mark(err, ErrRedisFenceGCUnsafe), "protected retirement authorization")
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if f.commitTSFenceVersion.Load() < prefixCommitTSFenceVersion ||
		(f.replicatedPins != nil && f.replicatedPins.snapshot().Pins.oldest() != 0) {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	enabled, err := PrepareEvidenceEnabled(ctx, f.store)
	if err != nil {
		return errors.WithStack(err)
	}
	if !enabled {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	if err := verifyInternalRecordGCMigrationGuardsIdle(ctx, f.store); err != nil {
		return err
	}
	if err := f.verifyRedisFenceGCTransactionDrain(ctx); err != nil {
		return err
	}
	return f.verifyProtectedRedisFenceGCOwner(ctx, st, policy.Identity, c)
}

func (f *kvFSM) verifyProtectedRedisFenceGCOwner(ctx context.Context, st protectedRedisFenceGCStore,
	identity raftbootstrap.Identity, c ProtectedRedisFenceGCCommand,
) error {
	view, err := readMigrationServingState(ctx, f.store)
	if err != nil {
		return err
	}
	owner, err := generationOwnerByRoute(view, identity.Group, c.RouteID)
	if err != nil || owner.JobID != c.JobID || owner.MinWriteTSExclusive != c.Batch.WriteFloor {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	decision, err := distribution.ParticipantCommit(ctx, st, c.JobID)
	if errors.Is(err, store.ErrKeyNotFound) {
		return errors.Wrap(errors.Mark(err, ErrRedisFenceGCUnsafe), "protected retirement authorization")
	}
	if err != nil {
		return errors.WithStack(err)
	}
	scope, err := ProtectedRedisFenceGCScope(identity, owner, decision)
	if err != nil || scope != c.Batch.Scope {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	return verifyProtectedRedisFenceCandidates(c.Batch.Candidates, owner, decision)
}

func protectedRedisFenceKeyOwned(key []byte, owner store.MigrationOwnershipState) bool {
	routed := routeOwnershipKey(key)
	return bytes.Compare(routed, owner.RouteStart) >= 0 &&
		(len(owner.RouteEnd) == 0 || bytes.Compare(routed, owner.RouteEnd) < 0)
}

func verifyProtectedRedisFenceCandidates(candidates []store.RedisFenceRetirement, owner store.MigrationOwnershipState,
	decision distribution.MigrationDecision,
) error {
	for _, candidate := range candidates {
		if !store.IsRedisFenceKey(candidate.Key) {
			return errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
		}
		if !protectedRedisFenceKeyOwned(candidate.Key, owner) {
			return errors.WithStack(ErrRedisFenceGCUnsafe)
		}
		if _, _, err := committedBracket(decision, candidate.Key, nextScanCursor(candidate.Key)); err != nil {
			return errors.Join(ErrRedisFenceGCUnsafe, err)
		}
	}
	return nil
}
