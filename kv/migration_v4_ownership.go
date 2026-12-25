package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const v4OwnershipFrame = "\xf4V4O"

// V4OwnershipCommand carries the exact decision read at the protected
// catalog barrier. The participant rechecks its own preparation locally.
type V4OwnershipCommand struct {
	Decision               distribution.MigrationDecision
	Abort                  *distribution.MigrationAbort `json:",omitempty"`
	Witness                raftbootstrap.Witness
	Term                   uint64
	ReleaseHistory         bool `json:",omitempty"`
	InheritRedisFenceFloor bool `json:",omitempty"`
}

func MarshalV4Ownership(c V4OwnershipCommand) ([]byte, error) {
	if !c.valid() {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	raw, err := json.Marshal(c)
	if err != nil || len(raw) > maxMarshaledCommandSize-len(v4OwnershipFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(v4OwnershipFrame), raw...), nil
}

func (c V4OwnershipCommand) valid() bool {
	if c.Term == 0 {
		return false
	}
	d := c.Decision
	if c.Abort != nil {
		return c.validAbort()
	}
	return d.CommitVersion > d.Cut.Version && c.matchesParticipant(d.Cut) &&
		(!c.InheritRedisFenceFloor || c.Witness.Group == d.Cut.TargetGroup)
}

func (c V4OwnershipCommand) validAbort() bool {
	d := c.Decision
	return !c.ReleaseHistory && !c.InheritRedisFenceFloor && d.Cut.JobID == 0 && d.CommitVersion == 0 && v4UndecidedReservation(c.Abort.Cut) &&
		c.Abort.Version > c.Abort.Cut.Version && c.matchesParticipant(c.Abort.Cut)
}

func (c V4OwnershipCommand) matchesParticipant(cut distribution.MigrationCut) bool {
	return c.Witness.Group == cut.Source.GroupID || c.Witness.Group == cut.TargetGroup
}

func decodeV4Ownership(raw []byte) (V4OwnershipCommand, error) {
	var c V4OwnershipCommand
	if len(raw) > maxMarshaledCommandSize {
		return c, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(raw[len(v4OwnershipFrame):], &c); err != nil {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalV4Ownership(c)
	if err != nil || !bytes.Equal(raw, canonical) {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	return c, nil
}

type v4OwnershipStore interface {
	v4SourcePrepareStore
	store.MigrationOwnershipStore
}

func (f *kvFSM) applyV4Ownership(ctx context.Context, raw []byte) any {
	st, ok := f.store.(v4OwnershipStore)
	entry, indexed := f.v4ParticipantApplyIdentity(raw)
	if !ok || !indexed {
		return haltErr(errors.WithStack(ErrInvalidRequest))
	}
	c, err := decodeV4Ownership(raw)
	if err != nil {
		return haltErr(err)
	}
	if c.Term != entry.Term {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	err = st.ApplyRaftEntry(ctx, entry.Index, func(tx context.Context) error {
		return f.stageV4Ownership(tx, st, c, entry)
	})
	if err == nil {
		return nil
	}
	if errors.IsAny(err, store.ErrMigrationOwnership, store.ErrInvalidExportBudget) {
		return errors.WithStack(err)
	}
	return haltErr(err)
}

func (f *kvFSM) stageV4Ownership(ctx context.Context, st v4OwnershipStore, c V4OwnershipCommand, entry raftengine.AppliedEntryIdentity) error {
	replay, err := store.StageRaftEntryProgress(ctx, entry.Index)
	if err != nil {
		return errors.WithStack(err)
	}
	if c.Abort != nil {
		return f.stageV4Abort(ctx, st, c, replay)
	}
	if err := c.Decision.ValidatePublished(); err != nil {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	done, err := v4DecisionAlreadyApplied(ctx, st, c)
	if err != nil {
		return err
	}
	if replay {
		if done {
			return nil
		}
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if done && !c.ReleaseHistory {
		return nil
	}
	return f.publishV4CommitAndReleaseHistory(ctx, st, c, entry.Index, done)
}

func (f *kvFSM) publishV4CommitAndReleaseHistory(ctx context.Context, st v4OwnershipStore, c V4OwnershipCommand, index uint64, done bool) error {
	_, _, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return err
	}
	if !done {
		if err := c.publishV4Participant(ctx, st, index); err != nil {
			return err
		}
	}
	if !c.ReleaseHistory {
		return nil
	}
	return releaseV4CommitHistory(ctx, st, c)
}

func releaseV4CommitHistory(ctx context.Context, st v4OwnershipStore, c V4OwnershipCommand) error {
	hold, _, held, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil || !held || hold.Source.JobID != c.Decision.Cut.JobID {
		return errors.WithStack(err)
	}
	var prepared store.MVCCHistoryHold
	if c.Witness.Group == c.Decision.Cut.Source.GroupID {
		receipt, err := v4SourceCommitPreparation(ctx, st, c.Decision)
		if err != nil {
			return err
		}
		prepared = receipt.Hold
	} else {
		receipt, err := v4TargetCommitPreparation(ctx, st, c.Decision)
		if err != nil {
			return err
		}
		prepared = receipt.Hold
	}
	err = store.StageV4CommitHistoryRelease(ctx, st, prepared)
	if errors.Is(err, store.ErrStaleMVCCHistoryHold) {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return errors.WithStack(err)
}

func v4DecisionAlreadyApplied(ctx context.Context, st v4OwnershipStore, c V4OwnershipCommand) (bool, error) {
	decision := c.Decision
	old, err := distribution.ParticipantCommit(ctx, st, decision.Cut.JobID)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	first, err := json.Marshal(old)
	if err != nil {
		return false, errors.WithStack(err)
	}
	second, err := json.Marshal(decision)
	if err != nil || !bytes.Equal(first, second) {
		return false, errors.Join(store.ErrMigrationOwnership, err)
	}
	state, err := c.ownershipState()
	if err != nil {
		return false, err
	}
	return v4PublishedCertificate(ctx, st, state)
}

func v4PublishedCertificate(ctx context.Context, st v4OwnershipStore, want store.MigrationOwnershipState) (bool, error) {
	view, err := st.MigrationServingState(ctx)
	if err != nil {
		return false, errors.WithStack(err)
	}
	for _, guard := range view.Readiness {
		if guard.JobID == want.JobID && guard.Armed {
			return false, nil
		}
	}
	for _, owner := range view.Ownership {
		if matchesV4PublishedCertificate(owner, want) {
			return true, nil
		}
	}
	return false, nil
}

func matchesV4PublishedCertificate(owner, want store.MigrationOwnershipState) bool {
	if !sameV4PublishedOwner(owner, want) || !store.MigrationOwnershipEvidenceValid(owner) {
		return false
	}
	for _, receipt := range owner.Receipts {
		if matchesGenerationPromotionReceipt(receipt, want.ConfigurationIndex, want.CatalogVersion, want.DescriptorHash) {
			return true
		}
	}
	return false
}

func sameV4PublishedOwner(owner, want store.MigrationOwnershipState) bool {
	return owner.JobID == want.JobID && owner.LocalGroupID == want.LocalGroupID && owner.Role == want.Role &&
		owner.OwnerGroupID == want.OwnerGroupID && owner.Generation == want.Generation &&
		owner.RouteID == want.RouteID && bytes.Equal(owner.DescriptorHash, want.DescriptorHash)
}

func (c V4OwnershipCommand) publishV4Participant(ctx context.Context, st v4OwnershipStore, index uint64) error {
	d := c.Decision
	state, err := c.ownershipState()
	if err != nil {
		return err
	}
	if state.Role == store.MigrationNonOwner {
		if err := verifyV4SourceCommitReceipt(ctx, st, d, c.Witness.ConfigurationIndex); err != nil {
			return err
		}
		return errors.WithStack(d.StageSourceNonOwnership(ctx, st, state, index))
	}
	receipt, err := verifyV4TargetCommitSeals(ctx, st, d, c.Witness.ConfigurationIndex)
	if err != nil {
		return err
	}
	if err := c.stageV4TargetRedisFenceFloor(ctx, st, receipt); err != nil {
		return err
	}
	return errors.WithStack(d.StageTargetOwnership(ctx, st, state, index))
}

func (c V4OwnershipCommand) stageV4TargetRedisFenceFloor(ctx context.Context, st v4OwnershipStore, receipt V4TargetPreparation) error {
	floor := receipt.RedisFenceFloor
	if c.InheritRedisFenceFloor != (floor != 0) || floor > c.Decision.Cut.FenceTS {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if floor == 0 {
		return nil
	}
	writer, ok := st.(redisFenceFloorWriter)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return errors.WithStack(writer.StageInheritedRedisFenceFloor(ctx, floor))
}

func (c V4OwnershipCommand) ownershipState() (store.MigrationOwnershipState, error) {
	d := c.Decision
	reservation, err := d.Cut.ReservationDigest()
	if err != nil {
		return store.MigrationOwnershipState{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	target := d.Target()
	digest, err := distribution.OwnershipPartitionDescriptorHash(target)
	if err != nil {
		return store.MigrationOwnershipState{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	role := store.MigrationNonOwner
	if c.Witness.Group == target.GroupID {
		role = store.MigrationOwner
	}
	return store.MigrationOwnershipState{
		Generation: V4OwnershipGeneration(reservation), JobID: d.Cut.JobID, LocalGroupID: c.Witness.Group, OwnerGroupID: target.GroupID,
		Role: role, CatalogVersion: d.CommitVersion, ConfigurationIndex: c.Witness.ConfigurationIndex,
		RouteStart: target.Start, RouteEnd: target.End, RouteID: target.RouteID, ParentRouteID: target.ParentRouteID,
		DescriptorHash: digest, MinWriteTSExclusive: target.MinWriteTSExclusive, WriteFloorKnown: true,
	}, nil
}

func verifyV4SourceCommitReceipt(ctx context.Context, st store.RaftControlMetadataStore, d distribution.MigrationDecision, configuration uint64) error {
	source, err := v4SourceCommitPreparation(ctx, st, d)
	if err != nil {
		return err
	}
	if source.Hold.ConfigurationIndex != configuration {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	for _, bracket := range d.Exports {
		got, err := store.ReadV4SourceTerminal(ctx, st, d.Cut.JobID, bracket.BracketID)
		if err != nil {
			return classifyV4CommitPrerequisite(err)
		}
		if !bytes.Equal(got[:sha256.Size], bracket.Header[:]) || !bytes.Equal(got[sha256.Size:], bracket.Seal[:]) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
	}
	return nil
}

func v4SourceCommitPreparation(ctx context.Context, st store.RaftControlMetadataStore, d distribution.MigrationDecision) (V4SourcePreparation, error) {
	source, err := ReadV4SourcePreparation(ctx, st, d.Cut.JobID)
	if err != nil {
		return source, classifyV4CommitPrerequisite(err)
	}
	raw, err := json.Marshal(source)
	if err != nil {
		return source, errors.WithStack(err)
	}
	reservation, err := d.Cut.ReservationDigest()
	if err != nil || source.Reservation != reservation || source.PrepareEntry.Index == 0 ||
		source.FenceTS != d.Cut.FenceTS || source.Manifest != d.Manifest || sha256.Sum256(raw) != d.Cut.SourcePrepare {
		return source, errors.Join(store.ErrMigrationOwnership, err)
	}
	return source, nil
}

func verifyV4TargetCommitSeals(ctx context.Context, st store.RaftControlMetadataStore, d distribution.MigrationDecision,
	configuration uint64,
) (V4TargetPreparation, error) {
	receipt, err := v4TargetCommitPreparation(ctx, st, d)
	if err != nil {
		return receipt, err
	}
	if receipt.Hold.ConfigurationIndex != configuration {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	for _, bracket := range d.Exports {
		seal, err := store.ReadV4TargetSeal(ctx, st, d.Cut.JobID, bracket.BracketID)
		if err != nil {
			return receipt, classifyV4CommitPrerequisite(err)
		}
		var decoded pb.MigrationV4Seal
		if err := pb.UnmarshalMigrationV4(seal, &decoded); err != nil {
			return receipt, errors.WithStack(err)
		}
		if sha256.Sum256(seal) != bracket.Seal || !bytes.Equal(decoded.HeaderDigest, bracket.Header[:]) {
			return receipt, errors.WithStack(store.ErrMigrationOwnership)
		}
	}
	return receipt, nil
}

// V4TargetCommitRedisFenceFloor reads the floor bound to the catalog decision.
func V4TargetCommitRedisFenceFloor(ctx context.Context, st store.RaftControlMetadataStore, d distribution.MigrationDecision) (uint64, error) {
	receipt, err := v4TargetCommitPreparation(ctx, st, d)
	return receipt.RedisFenceFloor, err
}

func v4TargetCommitPreparation(ctx context.Context, st store.RaftControlMetadataStore, d distribution.MigrationDecision) (V4TargetPreparation, error) {
	var receipt V4TargetPreparation
	raw, err := store.ReadV4TargetPreparation(ctx, st, d.Cut.JobID)
	if err != nil {
		return receipt, classifyV4CommitPrerequisite(err)
	}
	if sha256.Sum256(raw) != d.Cut.TargetPrepare {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return receipt, errors.WithStack(err)
	}
	reservation, err := d.Cut.ReservationDigest()
	if err != nil || receipt.Reservation != reservation || receipt.Watermark != d.Cut.TargetWatermark {
		return receipt, errors.Join(store.ErrMigrationOwnership, err)
	}
	return receipt, nil
}

func classifyV4CommitPrerequisite(err error) error {
	if errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return errors.WithStack(err)
}
