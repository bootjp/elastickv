package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/protobuf/proto"
)

// CommittedBracket is read at a source Raft barrier. Pages must come from
// the same durable export as Header and Seal, never a fresh scan.
type CommittedBracket struct {
	Header, Seal []byte
	Page         func(context.Context, [32]byte, uint64) ([]byte, error)
}

var errBracketMismatch = errors.New("migration v4 bracket or acknowledgement mismatch")

// TransferCommittedBracket retries from the immutable opening on every run.
// The target deduplicates each page. A returned seal is a transfer receipt,
// not an ownership decision or permission to retire source data.
func TransferCommittedBracket(ctx context.Context, client pb.MigrationV4Client, source CommittedBracket) ([32]byte, error) {
	var empty [32]byte
	if client == nil || source.Page == nil {
		return empty, errBracketMismatch
	}
	var opening pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(source.Header, &opening); err != nil {
		return empty, errors.WithStack(err)
	}
	var seal pb.MigrationV4Seal
	if err := pb.UnmarshalMigrationV4(source.Seal, &seal); err != nil {
		return empty, errors.WithStack(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(opening.Header)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	header := sha256.Sum256(raw)
	if !matchesBracket(header, opening.Header, &seal) {
		return empty, errBracketMismatch
	}
	codec := grpc.ForceCodecV2(migrationV4Codec{encoding.GetCodecV2(grpcproto.Name)})
	ack, err := client.OpenJob(ctx, &opening, codec)
	if err != nil {
		return empty, errors.Wrap(err, "open migration bracket")
	}
	if !bytes.Equal(ack.GetHeaderDigest(), header[:]) {
		return empty, errBracketMismatch
	}
	if err := source.transferPages(ctx, client, header, &seal, codec); err != nil {
		return empty, err
	}
	return sealTransferredBracket(ctx, client, &seal, sha256.Sum256(source.Seal), codec)
}

func matchesBracket(id [32]byte, h *pb.MigrationV4JobHeader, s *pb.MigrationV4Seal) bool {
	return bytes.Equal(id[:], s.HeaderDigest) && bytes.Equal(h.PhysicalEnd, s.RangeEnd)
}

type bracketStream struct {
	digest hash.Hash
	count  uint64
}

func (s *bracketStream) observe(page *pb.MigrationV4Page, seal *pb.MigrationV4Seal) error {
	n := uint64(len(page.OrderedEvents.Events))
	if n > seal.EventCount-s.count {
		return errBracketMismatch
	}
	s.count += n
	// MigrationV4Events contains only a repeated field, so concatenating
	// canonical encodings produces the encoding of the combined stream.
	events, err := (proto.MarshalOptions{Deterministic: true}).Marshal(page.OrderedEvents)
	if err != nil {
		return errors.WithStack(err)
	}
	s.digest.Write(events)
	if page.Terminal && (s.count != seal.EventCount || !bytes.Equal(s.digest.Sum(nil), seal.StreamDigest)) {
		return errBracketMismatch
	}
	return nil
}

func (source CommittedBracket) transferPages(ctx context.Context, client pb.MigrationV4Client, header [32]byte, seal *pb.MigrationV4Seal, codec grpc.CallOption) error {
	stream := bracketStream{digest: sha256.New()}
	var prior *pb.MigrationV4Cursor
	for seq := uint64(1); ; seq++ {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		raw, err := source.Page(ctx, header, seq)
		if err != nil {
			return errors.Wrapf(err, "load migration page %d", seq)
		}
		page := new(pb.MigrationV4Page)
		if err := pb.UnmarshalMigrationV4(raw, page); err != nil {
			return errors.WithStack(err)
		}
		if !matchesExportPosition(page, seal, prior, seq) {
			return errBracketMismatch
		}
		if err := stream.observe(page, seal); err != nil {
			return err
		}
		if err := stageTransferPage(ctx, client, page, sha256.Sum256(raw), codec); err != nil {
			return err
		}
		if page.Terminal {
			break
		}
		prior = page.NextCursor
	}
	return nil
}

func matchesExportPosition(page *pb.MigrationV4Page, seal *pb.MigrationV4Seal, prior *pb.MigrationV4Cursor, seq uint64) bool {
	return page.Sequence == seq && bytes.Equal(page.HeaderDigest, seal.HeaderDigest) && proto.Equal(page.PriorCursor, prior) && page.Terminal == (seq == seal.TerminalSequence)
}

func stageTransferPage(ctx context.Context, client pb.MigrationV4Client, page *pb.MigrationV4Page, digest [32]byte, codec grpc.CallOption) error {
	ack, err := client.StagePage(ctx, page, codec)
	if err != nil {
		return errors.Wrapf(err, "stage migration page %d", page.Sequence)
	}
	if ack.GetSequence() != page.Sequence || !bytes.Equal(ack.GetHeaderDigest(), page.HeaderDigest) || !bytes.Equal(ack.GetPageDigest(), digest[:]) {
		return errBracketMismatch
	}
	return nil
}

func sealTransferredBracket(ctx context.Context, client pb.MigrationV4Client, seal *pb.MigrationV4Seal, digest [32]byte, codec grpc.CallOption) ([32]byte, error) {
	ack, err := client.SealBracket(ctx, seal, codec)
	if err != nil {
		return [32]byte{}, errors.Wrap(err, "seal migration bracket")
	}
	if !bytes.Equal(ack.GetHeaderDigest(), seal.HeaderDigest) || !bytes.Equal(ack.GetSealDigest(), digest[:]) {
		return [32]byte{}, errBracketMismatch
	}
	return digest, nil
}
