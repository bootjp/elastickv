package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// V4SourceCheckpointResolver authenticates the source and resolves an exact
// opening and checkpoint at the source's applied barrier. The resolver must
// reject ambiguous or unauthorized groups before returning any checkpoint.
type V4SourceCheckpointResolver func(context.Context, [32]byte, uint64) (distribution.MigrationCut, []byte, kv.V4SourceExportCheckpoint, error)

type MigrationV4Receiver struct {
	pb.UnimplementedMigrationV4Server
	target    *Internal
	admission kv.OperationAdmission
	resolve   V4SourceCheckpointResolver
}

// NewMigrationV4Receiver is installed behind the runtime's protected RPC
// admission. The incoming RPC cannot substitute its own source evidence.
func NewMigrationV4Receiver(target *Internal, admission kv.OperationAdmission, resolve V4SourceCheckpointResolver) *MigrationV4Receiver {
	return &MigrationV4Receiver{target: target, admission: admission, resolve: resolve}
}

func (r *MigrationV4Receiver) OpenJob(ctx context.Context, opening *pb.MigrationV4AuthenticatedHeader) (*pb.MigrationV4HeaderAck, error) {
	if opening.GetHeader() == nil {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(opening.GetHeader())
	if err != nil {
		return nil, migrationV4RPCError(err)
	}
	ack, err := r.apply(ctx, sha256.Sum256(raw), 1, opening)
	if err != nil {
		return nil, err
	}
	result, ok := ack.(*pb.MigrationV4HeaderAck)
	if !ok {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	return result, nil
}

func (r *MigrationV4Receiver) StagePage(ctx context.Context, page *pb.MigrationV4Page) (*pb.MigrationV4PageAck, error) {
	ack, err := r.applyPayload(ctx, page.GetHeaderDigest(), page.GetSequence(), page)
	if err != nil {
		return nil, err
	}
	result, ok := ack.(*pb.MigrationV4PageAck)
	if !ok {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	return result, nil
}

func (r *MigrationV4Receiver) SealBracket(ctx context.Context, seal *pb.MigrationV4Seal) (*pb.MigrationV4SealAck, error) {
	ack, err := r.applyPayload(ctx, seal.GetHeaderDigest(), seal.GetTerminalSequence(), seal)
	if err != nil {
		return nil, err
	}
	result, ok := ack.(*pb.MigrationV4SealAck)
	if !ok {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	return result, nil
}

func (r *MigrationV4Receiver) applyPayload(ctx context.Context, header []byte, sequence uint64, message proto.Message) (proto.Message, error) {
	if len(header) != sha256.Size || sequence == 0 {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	return r.apply(ctx, [32]byte(header), sequence, message)
}

func (r *MigrationV4Receiver) apply(ctx context.Context, header [32]byte, sequence uint64, message proto.Message) (proto.Message, error) {
	if r.target == nil || r.admission == nil || r.resolve == nil {
		return nil, migrationV4RPCError(store.ErrNotSupported)
	}
	cut, opening, checkpoint, err := r.resolve(ctx, header, sequence)
	if err != nil {
		return nil, migrationV4RPCError(err)
	}
	want, open, seal := v4TransferOperation(message, opening, checkpoint)
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil || len(want) == 0 || !bytes.Equal(raw, want) {
		return nil, migrationV4RPCError(errBracketMismatch)
	}
	result, err := r.target.applyV4TargetCheckpoint(ctx, cut, checkpoint, seal, open, r.admission)
	if err != nil {
		return nil, migrationV4RPCError(err)
	}
	return result, nil
}

func v4TransferOperation(message proto.Message, opening []byte, checkpoint kv.V4SourceExportCheckpoint) ([]byte, bool, bool) {
	switch message.(type) {
	case *pb.MigrationV4AuthenticatedHeader:
		return opening, true, false
	case *pb.MigrationV4Page:
		return checkpoint.Canonical, false, false
	case *pb.MigrationV4Seal:
		return checkpoint.Seal, false, true
	default:
		return nil, false, false
	}
}

func migrationV4RPCError(err error) error {
	code := codes.Unavailable
	if errors.IsAny(err, errBracketMismatch, store.ErrMigrationOwnership, store.ErrInvalidExportBudget) {
		code = codes.FailedPrecondition
	}
	return errors.WithStack(status.Error(code, "protected V4 transfer rejected"))
}
