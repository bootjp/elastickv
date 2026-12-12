package adapter

import (
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type migrationV4Server struct {
	pb.UnimplementedMigrationV4Server
	token string
}

// NewMigrationV4Server serves the authenticated transport for the fenced V4
// protocol. The Raft listener must decode the original wire bytes canonically.
func NewMigrationV4Server(token string) pb.MigrationV4Server {
	return &migrationV4Server{token: token}
}

func (s *migrationV4Server) OpenJob(ctx context.Context, _ *pb.MigrationV4AuthenticatedHeader) (*pb.MigrationV4HeaderAck, error) {
	return nil, s.rejectMutation(ctx)
}

func (s *migrationV4Server) StagePage(ctx context.Context, _ *pb.MigrationV4Page) (*pb.MigrationV4PageAck, error) {
	return nil, s.rejectMutation(ctx)
}

func (s *migrationV4Server) SealBracket(ctx context.Context, _ *pb.MigrationV4Seal) (*pb.MigrationV4SealAck, error) {
	return nil, s.rejectMutation(ctx)
}

func (s *migrationV4Server) rejectMutation(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok || !splitMigrationTLSProtectedTransport(p.AuthInfo) {
		return errors.WithStack(status.Error(codes.Unauthenticated, "migration v4 requires TLS"))
	}
	if err := checkBearerToken(ctx, s.token, "split migration"); err != nil {
		return err
	}
	// Enabling proposals requires a replicated V4 activation and a job-bound
	// receipt in both groups. At admission, pin the committed fenced catalog
	// descriptor, ownership generation, lineage and stable configuration of
	// each group, and verify every voter and learner has applied activation
	// and confirmed its group's hold with no pending watermark. The receipt
	// must bind these to the cut after draining both interpretations of alias
	// writes.
	//
	// The indexed FSM apply handler must recheck that binding against current
	// replicated state before any mutation, including replay. Page and seal
	// requests must resolve the digest to the committed OpenJob header and
	// verify source evidence and the durable page chain during apply. This
	// requires deterministic access to the replicated cross-group receipt,
	// including invalidation on configuration, generation, or hold changes.
	// The catalog validator only checks the pinned catalog and the store
	// transfer API depends on trusted apply callbacks for the rest.
	return errors.WithStack(status.Error(codes.Unavailable, "migration v4 requires replicated activation and current all-member job authority"))
}

func (s *migrationV4Server) RetireSourceBracket(ctx context.Context, _ *pb.MigrationV4RetireSourceBracketRequest) (*pb.MigrationV4RetireSourceBracketResult, error) {
	return nil, s.rejectMutation(ctx)
}
