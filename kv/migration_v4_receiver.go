package kv

import (
	"bytes"
	"context"
	"crypto/sha256"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// PreparedBracket is resolved from applied participant state, not the RPC.
// The caller may publish an acknowledgement only after indexed apply commits.
type PreparedBracket struct {
	Group      uint64
	Header     []byte
	SealDigest [sha256.Size]byte
	Authority  store.MigrationV4TransferAuthority
}

// Stage verifies the canonical operation against the prepared cut and keeps
// all data private, including after a successful seal.
func (p PreparedBracket) Stage(ctx context.Context, st store.RaftControlMetadataStore, op proto.Message) (proto.Message, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(op)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	tr, err := store.OpenMigrationV4Transfer(ctx, st, p.Group, p.Header, store.MigrationV4PageLimits{}, p.Authority)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return p.stageOperation(tr, op, raw)
}

func (p PreparedBracket) stageOperation(tr *store.MigrationV4Transfer, op proto.Message, raw []byte) (proto.Message, error) {
	switch msg := op.(type) {
	case *pb.MigrationV4AuthenticatedHeader:
		if !bytes.Equal(raw, p.Header) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		digest, err := tr.StageHeader()
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return &pb.MigrationV4HeaderAck{HeaderDigest: digest[:]}, nil
	case *pb.MigrationV4Page:
		ack, err := tr.StagePage(raw, sha256.Sum256(raw))
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return &pb.MigrationV4PageAck{HeaderDigest: ack.HeaderDigest, Sequence: ack.Sequence, PageDigest: ack.PageDigest}, nil
	case *pb.MigrationV4Seal:
		digest := sha256.Sum256(raw)
		if digest != p.SealDigest {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		if err := tr.StageSeal(raw); err != nil {
			return nil, errors.WithStack(err)
		}
		return &pb.MigrationV4SealAck{HeaderDigest: bytes.Clone(msg.HeaderDigest), SealDigest: digest[:]}, nil
	default:
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
}
