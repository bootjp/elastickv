package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// TransferV4SourceBracket sends a sealed export through the existing
// transfer protocol. The client must address the protected target leader.
func (i *Internal) TransferV4SourceBracket(ctx context.Context, client pb.MigrationV4Client, cut distribution.MigrationCut,
	watermark, bracket, terminalSequence uint64, admission kv.OperationAdmission,
) ([32]byte, error) {
	source, err := i.openV4SourceBracket(ctx, cut, watermark, bracket, terminalSequence, admission)
	if err != nil {
		return [32]byte{}, err
	}
	return TransferCommittedBracket(ctx, client, source)
}

func (i *Internal) openV4SourceBracket(ctx context.Context, cut distribution.MigrationCut, watermark, bracket, terminalSequence uint64,
	admission kv.OperationAdmission,
) (result CommittedBracket, err error) {
	st, ok := i.store.(v4HistoryStore)
	if !ok || admission == nil || cut.Source.GroupID != i.migrationExportGroupID {
		return result, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, cut.Source.GroupID, kv.AdmissionMaintenance)
	if err != nil {
		return result, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			result, err = CommittedBracket{}, errors.Join(err, finishErr)
		}
	}()
	if _, err := i.v4ParticipantReadTerm(ctx); err != nil {
		return result, err
	}
	prepared, err := kv.ReadV4SourcePreparation(ctx, st, cut.JobID)
	if err != nil {
		return result, errors.WithStack(err)
	}
	if err := kv.CheckV4SourceExportBinding(cut, watermark, prepared); err != nil {
		return result, errors.WithStack(err)
	}
	return openCommittedV4SourceBracket(ctx, st, cut, prepared, bracket, terminalSequence)
}

func openCommittedV4SourceBracket(ctx context.Context, st store.RaftControlMetadataStore, cut distribution.MigrationCut,
	prepared kv.V4SourcePreparation, bracket, terminalSequence uint64,
) (CommittedBracket, error) {
	opening, err := kv.ReadV4SourceExportOpening(ctx, st, migrationwire.Codec{}, cut, prepared, bracket)
	if err != nil {
		return CommittedBracket{}, errors.WithStack(err)
	}
	terminal, err := kv.ReadV4SourceExportCheckpoint(ctx, st, cut.JobID, bracket, terminalSequence)
	if err != nil {
		return CommittedBracket{}, errors.WithStack(err)
	}
	headerDigest, err := verifyV4CommittedSeal(opening, terminal)
	if err != nil {
		return CommittedBracket{}, err
	}
	source := CommittedBracket{Header: opening.Header, Seal: terminal.Seal}
	source.Page = func(ctx context.Context, header [32]byte, sequence uint64) ([]byte, error) {
		if header != headerDigest || sequence == 0 || sequence > terminalSequence {
			return nil, errBracketMismatch
		}
		checkpoint, err := kv.ReadV4SourceExportCheckpoint(ctx, st, cut.JobID, bracket, sequence)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if checkpoint.Applied.Index > terminal.Applied.Index {
			return nil, errBracketMismatch
		}
		return checkpoint.Canonical, nil
	}
	return source, nil
}

func verifyV4CommittedSeal(opening kv.V4TargetBracket, terminal kv.V4SourceExportCheckpoint) ([32]byte, error) {
	var header pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(opening.Header, &header); err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	var seal pb.MigrationV4Seal
	if err := pb.UnmarshalMigrationV4(terminal.Seal, &seal); err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(header.Header)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	digest := sha256.Sum256(raw)
	if !bytes.Equal(seal.HeaderDigest, digest[:]) || seal.TerminalSequence != terminal.Sequence ||
		terminal.Sequence > opening.MaxPages || seal.EventCount != terminal.Count {
		return [32]byte{}, errBracketMismatch
	}
	return digest, nil
}
