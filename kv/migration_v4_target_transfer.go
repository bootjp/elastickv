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
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

const v4TargetTransferFrame = "\xf4V4P"

// V4TargetTransferCommand carries a checkpoint resolved from the source's
// applied Raft state by the protected controller. No RPC is made during apply.
type V4TargetTransferCommand struct {
	Cut        distribution.MigrationCut
	Witness    raftbootstrap.Witness
	Term       uint64
	Checkpoint V4SourceExportCheckpoint
	Seal       bool
	Open       bool `json:",omitempty"`
}

func MarshalV4TargetTransfer(c V4TargetTransferCommand) ([]byte, error) {
	if !c.valid() {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	raw, err := json.Marshal(c)
	if err != nil || len(raw) > maxMarshaledCommandSize-len(v4TargetTransferFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(v4TargetTransferFrame), raw...), nil
}

func (c V4TargetTransferCommand) valid() bool {
	return c.Term != 0 && c.Witness.Group == c.Cut.TargetGroup && v4UndecidedReservation(c.Cut) &&
		c.Checkpoint.validStored() && (!c.Seal || len(c.Checkpoint.Seal) != 0) && (!c.Open || !c.Seal)
}

func decodeV4TargetTransfer(raw []byte) (V4TargetTransferCommand, error) {
	var c V4TargetTransferCommand
	if len(raw) > maxMarshaledCommandSize {
		return c, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(raw[len(v4TargetTransferFrame):], &c); err != nil {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalV4TargetTransfer(c)
	if err != nil || !bytes.Equal(raw, canonical) {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	return c, nil
}

func (f *kvFSM) applyV4TargetTransfer(ctx context.Context, raw []byte) any {
	st, ok := f.store.(v4SourcePrepareStore)
	entry, indexed := f.v4ParticipantApplyIdentity(raw)
	if !ok || !indexed || f.migrationCodec == nil {
		return haltErr(errors.WithStack(ErrInvalidRequest))
	}
	command, err := decodeV4TargetTransfer(raw)
	if err != nil {
		return haltErr(err)
	}
	if command.Term != entry.Term {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	var ack proto.Message
	err = st.ApplyRaftEntry(ctx, entry.Index, func(tx context.Context) error {
		var err error
		ack, err = f.stageV4TargetTransfer(tx, st, command, entry)
		return err
	})
	if err == nil {
		return ack
	}
	if errors.IsAny(err, store.ErrMigrationOwnership, store.ErrInvalidExportBudget) {
		return errors.WithStack(err)
	}
	return haltErr(err)
}

func (f *kvFSM) stageV4TargetTransfer(ctx context.Context, st v4SourcePrepareStore, c V4TargetTransferCommand,
	entry raftengine.AppliedEntryIdentity,
) (proto.Message, error) {
	replay, err := store.StageRaftEntryProgress(ctx, entry.Index)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	receipt, err := readV4TransferReceipt(ctx, st, c)
	if err != nil {
		return nil, err
	}
	var guard store.TargetStagedReadinessState
	if !replay {
		if err := f.checkV4TargetTransferGuard(ctx, st, c, receipt); err != nil {
			return nil, err
		}
		guard, err = st.MigrationReadinessForJob(ctx, c.Cut.JobID)
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		if err != nil {
			return nil, errors.WithStack(err)
		}
	}
	return c.stageV4Checkpoint(ctx, st, f.migrationCodec, receipt.Hold, guard, replay)
}

func readV4TransferReceipt(ctx context.Context, st store.RaftControlMetadataStore, c V4TargetTransferCommand) (V4TargetPreparation, error) {
	var receipt V4TargetPreparation
	raw, err := store.ReadV4TargetPreparation(ctx, st, c.Cut.JobID)
	if errors.Is(err, store.ErrKeyNotFound) {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return receipt, errors.WithStack(err)
	}
	digest, err := c.Cut.ReservationDigest()
	if err != nil || receipt.Reservation != digest || receipt.SourcePrepared != c.Checkpoint.Prepared {
		return receipt, errors.Join(store.ErrMigrationOwnership, err)
	}
	return receipt, nil
}

func (f *kvFSM) checkV4TargetTransferGuard(ctx context.Context, st v4SourcePrepareStore,
	c V4TargetTransferCommand, receipt V4TargetPreparation,
) error {
	policy, _, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return err
	}
	if err := store.CheckV4ParticipantUndecided(ctx, st, c.Cut.JobID); err != nil {
		return errors.WithStack(err)
	}
	hold, _, held, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if !held || receipt.Activation != policy.RouteActivation || hold.PrepareIndex != receipt.Hold.PrepareIndex ||
		hold.Floor != receipt.Hold.Floor || !hold.SameHistoryJob(receipt.Hold) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func (c V4TargetTransferCommand) stageV4Checkpoint(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec,
	hold store.MVCCHistoryHold, guard store.TargetStagedReadinessState, replay bool,
) (proto.Message, error) {
	page := new(pb.MigrationV4Page)
	if err := pb.UnmarshalMigrationV4(c.Checkpoint.Canonical, page); err != nil || page.Sequence != c.Checkpoint.Sequence {
		return nil, errors.Join(store.ErrMigrationOwnership, err)
	}
	digest := [32]byte(page.HeaderDigest)
	bracket, last, err := c.preparedBracket(ctx, st, codec, digest)
	if err != nil {
		return nil, err
	}
	if !replay {
		want := V4TargetPrepareCommand{Cut: c.Cut, Source: V4SourcePreparation{FenceTS: bracket.Authority.Projection.Header.FencedCut}}
		if !want.matchesTargetGuard(guard, hold) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
	}
	return c.applyV4Checkpoint(ctx, st, bracket, page, last, replay)
}

func (c V4TargetTransferCommand) applyV4Checkpoint(ctx context.Context, st store.RaftControlMetadataStore, bracket PreparedBracket,
	page *pb.MigrationV4Page, last uint64, replay bool,
) (proto.Message, error) {
	if c.Open {
		return &pb.MigrationV4HeaderAck{HeaderDigest: page.HeaderDigest}, nil
	}
	if (replay || c.Seal) && page.Sequence > last || page.Sequence > last+1 {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	if c.Seal {
		return c.stageV4CheckpointSeal(ctx, st, bracket, page, replay)
	}
	if page.Sequence <= last {
		digest := c.Checkpoint.Evidence.Digest
		if err := store.VerifyV4StoredTargetPage(ctx, st, c.Cut.JobID, c.Checkpoint.Bracket,
			page.Sequence, c.Checkpoint.Canonical, digest); err != nil {
			return nil, errors.WithStack(err)
		}
		return &pb.MigrationV4PageAck{HeaderDigest: page.HeaderDigest, Sequence: page.Sequence, PageDigest: digest[:]}, nil
	}
	return bracket.Stage(ctx, st, page)
}

func (c V4TargetTransferCommand) stageV4CheckpointSeal(ctx context.Context, st store.RaftControlMetadataStore,
	bracket PreparedBracket, page *pb.MigrationV4Page, replay bool,
) (proto.Message, error) {
	seal := new(pb.MigrationV4Seal)
	if err := pb.UnmarshalMigrationV4(c.Checkpoint.Seal, seal); err != nil || !matchesV4TerminalCheckpoint(page, seal) {
		return nil, errors.Join(store.ErrMigrationOwnership, err)
	}
	digest := sha256.Sum256(c.Checkpoint.Seal)
	existing, err := store.ReadV4TargetSeal(ctx, st, c.Cut.JobID, c.Checkpoint.Bracket)
	if err == nil && bytes.Equal(existing, c.Checkpoint.Seal) {
		return &pb.MigrationV4SealAck{HeaderDigest: seal.HeaderDigest, SealDigest: digest[:]}, nil
	}
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return nil, errors.WithStack(err)
	}
	if replay || err == nil {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	bracket.SealDigest = digest
	return bracket.Stage(ctx, st, seal)
}

func matchesV4TerminalCheckpoint(page *pb.MigrationV4Page, seal *pb.MigrationV4Seal) bool {
	return page.Terminal && page.Sequence == seal.TerminalSequence && bytes.Equal(page.HeaderDigest, seal.HeaderDigest)
}

func (c V4TargetTransferCommand) preparedBracket(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec,
	digest [32]byte,
) (PreparedBracket, uint64, error) {
	id := c.Checkpoint.Bracket
	header, capacity, err := store.StoredGeneration(ctx, st, c.Cut.JobID, id, digest)
	if err != nil {
		return PreparedBracket{}, 0, errors.WithStack(err)
	}
	profile, last, err := store.ReadV4PreparedTransfer(ctx, st, c.Cut.JobID, id, digest)
	if err != nil {
		return PreparedBracket{}, 0, errors.WithStack(err)
	}
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(header, &auth); err != nil {
		return PreparedBracket{}, 0, errors.WithStack(err)
	}
	raw, err := codec.EncodeJobHeader(auth.Header)
	if err != nil || sha256.Sum256(raw) != digest {
		return PreparedBracket{}, 0, errors.Join(store.ErrMigrationOwnership, err)
	}
	projection, err := targetTransferProjection(c.Cut, auth.Header, id)
	if err != nil {
		return PreparedBracket{}, 0, err
	}
	return c.resolveV4Bracket(header, capacity, profile, codec, projection, auth, digest), last, nil
}

func (c V4TargetTransferCommand) resolveV4Bracket(header []byte, capacity store.GenerationCapacity, profile store.MigrationV4PageLimits, codec v4.Codec,
	projection store.MigrationV4BracketProjection, auth v4.AuthenticatedHeader, digest [32]byte,
) PreparedBracket {
	authority := store.MigrationV4TransferAuthority{
		Codec: codec, Projection: &projection,
		VerifyHeader: func(h *v4.AuthenticatedHeader) error {
			if !codec.EqualJobHeaders(auth.Header, h.Header) || !bytes.Equal(auth.AuthorityProof, h.AuthorityProof) {
				return errors.WithStack(store.ErrMigrationOwnership)
			}
			return nil
		},
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) { return profile, nil },
		SourcePageEvidence: func(_ context.Context, header [32]byte, seq uint64, _ store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
			if digest != header || seq != c.Checkpoint.Sequence {
				return store.MigrationV4PageEvidence{}, errors.WithStack(store.ErrMigrationOwnership)
			}
			return c.Checkpoint.Evidence, nil
		},
	}
	return PreparedBracket{Group: c.Cut.TargetGroup, Header: header, Capacity: capacity, Authority: authority}
}

func targetTransferProjection(cut distribution.MigrationCut, header *v4.JobHeader, id uint64) (store.MigrationV4BracketProjection, error) {
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil {
		return store.MigrationV4BracketProjection{}, errors.WithStack(err)
	}
	for _, entry := range manifest.Entries() {
		if entry.Disposition == distribution.MigrationV4Export && entry.BracketID == id && header.BracketID == id {
			return v4BracketProjection(header, entry), nil
		}
	}
	return store.MigrationV4BracketProjection{}, errors.WithStack(store.ErrMigrationOwnership)
}
