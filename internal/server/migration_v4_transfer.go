package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strconv"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const (
	v4TransferJobHeader     = "x-elastickv-migration-v4-job"
	v4TransferBracketHeader = "x-elastickv-migration-v4-bracket"
)

// The transfer metadata locates the reservation and bracket. It conveys no
// authority. Authorization and payload verification use the applied records.
type protectedV4Transfer struct {
	pb.UnimplementedMigrationV4Server
	participants *protectedV4Participants
}

func (s protectedV4Transfer) OpenJob(ctx context.Context, req *pb.MigrationV4AuthenticatedHeader) (*pb.MigrationV4HeaderAck, error) {
	return receiveV4Transfer(ctx, s.participants, (*adapter.MigrationV4Receiver).OpenJob, req)
}

func (s protectedV4Transfer) StagePage(ctx context.Context, req *pb.MigrationV4Page) (*pb.MigrationV4PageAck, error) {
	return receiveV4Transfer(ctx, s.participants, (*adapter.MigrationV4Receiver).StagePage, req)
}

func (s protectedV4Transfer) SealBracket(ctx context.Context, req *pb.MigrationV4Seal) (*pb.MigrationV4SealAck, error) {
	return receiveV4Transfer(ctx, s.participants, (*adapter.MigrationV4Receiver).SealBracket, req)
}

func receiveV4Transfer[Request, Reply any](ctx context.Context, p *protectedV4Participants,
	receive func(*adapter.MigrationV4Receiver, context.Context, Request) (Reply, error), req Request,
) (Reply, error) {
	var empty Reply
	receipt := peersession.CapturedReceipt(ctx)
	if receipt == nil || receipt.Message().Traffic != peersession.Control || receipt.Message().Group != p.root.Spec.ID ||
		receipt.Check(ctx) != nil {
		return empty, v4ParticipantRPCError(codes.PermissionDenied, peersession.ErrDenied)
	}
	headers, _ := metadata.FromIncomingContext(ctx)
	job := v4TransferPosition(headers.Get(v4TransferJobHeader))
	bracket := v4TransferPosition(headers.Get(v4TransferBracketHeader))
	receiver, err := p.transferReceiver(ctx, job, bracket, receipt.Message().From)
	if err != nil {
		return empty, err
	}
	result, err := receive(receiver, ctx, req)
	if err != nil {
		return empty, err
	}
	if err := receipt.Check(ctx); err != nil {
		return empty, v4ParticipantRPCError(codes.Unavailable, err)
	}
	return result, nil
}

func v4TransferPosition(values []string) uint64 {
	if len(values) != 1 {
		return 0
	}
	value, _ := strconv.ParseUint(values[0], 10, 64)
	return value
}

func (p *protectedV4Participants) transferReceiver(ctx context.Context, job, bracket, caller uint64) (*adapter.MigrationV4Receiver, error) {
	if job == 0 || job > store.MaxV4JobID || bracket == 0 {
		return nil, v4ParticipantRPCError(codes.InvalidArgument, kv.ErrInvalidRequest)
	}
	cut, err := p.readTransferReservation(ctx, job, caller)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	rt := clusterbootstrap.FindDefaultGroupRuntime(p.runtimes, cut.TargetGroup)
	target, _, err := localV4Participant(rt, p.token)
	if err != nil || target == nil {
		return nil, v4ParticipantRPCError(codes.Unavailable, errors.Join(raftengine.ErrNotLeader, err))
	}
	resolve := func(ctx context.Context, want [32]byte, sequence uint64) (distribution.MigrationCut, []byte, kv.V4SourceExportCheckpoint, error) {
		return p.resolveTransferCheckpoint(ctx, cut, want, bracket, sequence)
	}
	return adapter.NewMigrationV4Receiver(target, rt.BootstrapDomain.OperationAdmission, resolve), nil
}

func (p *protectedV4Participants) resolveTransferCheckpoint(ctx context.Context, cut distribution.MigrationCut,
	want [32]byte, bracket, sequence uint64,
) (distribution.MigrationCut, []byte, kv.V4SourceExportCheckpoint, error) {
	position := protectedV4ExportPosition{Bracket: bracket, Sequence: sequence}
	var result protectedV4Export
	err := p.request(ctx, cut, cut.Source.GroupID, v4ReadExport, position, &result)
	if err != nil {
		return cut, nil, result.Checkpoint, err
	}
	digest, _, err := v4OpeningDigest(result.Opening)
	if err != nil || digest != want || result.Checkpoint.Bracket != bracket || result.Checkpoint.Sequence != sequence {
		return cut, nil, result.Checkpoint, errors.Join(store.ErrMigrationOwnership, err)
	}
	return cut, result.Opening, result.Checkpoint, nil
}

func (p *protectedV4Participants) readTransferReservation(ctx context.Context, job, caller uint64) (distribution.MigrationCut, error) {
	var cut distribution.MigrationCut
	owned, finish, ts, err := beginProtectedV4RecoveryRead(ctx, p.root)
	if err != nil {
		return cut, err
	}
	if !p.currentCatalogLeader(caller) {
		return cut, finish(raftengine.ErrNotLeader)
	}
	cut, committed, err := p.catalog.RecoverMigrationAt(owned, job, ts)
	if err == nil && committed != nil {
		err = distribution.ErrMigrationDecision
	}
	return cut, finish(err)
}

func v4OpeningDigest(raw []byte) ([32]byte, uint64, error) {
	var opening pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(raw, &opening); err != nil {
		return [32]byte{}, 0, errors.WithStack(err)
	}
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(opening.GetHeader())
	return sha256.Sum256(payload), opening.GetHeader().GetBracketId(), errors.WithStack(err)
}

type v4TransferConnection struct {
	participants *protectedV4Participants
	address      string
	job, bracket uint64
}

func (c v4TransferConnection) Invoke(ctx context.Context, method string, req, reply any, opts ...grpc.CallOption) error {
	ctx = metadata.AppendToOutgoingContext(ctx, v4TransferJobHeader, strconv.FormatUint(c.job, 10),
		v4TransferBracketHeader, strconv.FormatUint(c.bracket, 10))
	root := c.participants.root
	return errors.WithStack(root.BootstrapNetwork.Control.InvokeMigrationV4Transfer(ctx, root.Spec.ID, c.address, method, req, reply, opts...))
}

func (v4TransferConnection) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.WithStack(store.ErrNotSupported)
}

type localV4TransferClient struct {
	participants *protectedV4Participants
	job, bracket uint64
}

func (c localV4TransferClient) OpenJob(ctx context.Context, opening *pb.MigrationV4AuthenticatedHeader, _ ...grpc.CallOption) (*pb.MigrationV4HeaderAck, error) {
	receiver, err := c.participants.transferReceiver(ctx, c.job, c.bracket, 0)
	if err != nil {
		return nil, err
	}
	result, err := receiver.OpenJob(ctx, opening)
	return result, errors.WithStack(err)
}

func (c localV4TransferClient) StagePage(ctx context.Context, page *pb.MigrationV4Page, _ ...grpc.CallOption) (*pb.MigrationV4PageAck, error) {
	receiver, err := c.participants.transferReceiver(ctx, c.job, c.bracket, 0)
	if err != nil {
		return nil, err
	}
	result, err := receiver.StagePage(ctx, page)
	return result, errors.WithStack(err)
}

func (c localV4TransferClient) SealBracket(ctx context.Context, seal *pb.MigrationV4Seal, _ ...grpc.CallOption) (*pb.MigrationV4SealAck, error) {
	receiver, err := c.participants.transferReceiver(ctx, c.job, c.bracket, 0)
	if err != nil {
		return nil, err
	}
	result, err := receiver.SealBracket(ctx, seal)
	return result, errors.WithStack(err)
}

func (localV4TransferClient) RetireSourceBracket(context.Context, *pb.MigrationV4RetireSourceBracketRequest, ...grpc.CallOption) (*pb.MigrationV4RetireSourceBracketResult, error) {
	return nil, errors.WithStack(store.ErrNotSupported)
}

type protectedV4TargetSeals struct {
	Preparation [32]byte
	Watermark   uint64
	Seals       [][32]byte
}

func readV4TargetSeals(ctx context.Context, rt *clusterbootstrap.GroupRuntime, meta store.RaftControlMetadataStore,
	cut distribution.MigrationCut, raw []byte,
) (protectedV4TargetSeals, error) {
	var result protectedV4TargetSeals
	if len(raw) != 0 {
		return result, kv.ErrInvalidRequest
	}
	err := readV4Participant(ctx, rt, func(read context.Context) error {
		rawReceipt, err := store.ReadV4TargetPreparation(read, meta, cut.JobID)
		if err != nil {
			return errors.WithStack(err)
		}
		var receipt kv.V4TargetPreparation
		if err := decodeV4Step(rawReceipt, &receipt); err != nil {
			return err
		}
		result.Preparation = sha256.Sum256(rawReceipt)
		result.Watermark = receipt.Watermark
		manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, entry := range manifest.Entries() {
			if entry.Disposition == distribution.MigrationV4Export {
				seal, err := store.ReadV4TargetSeal(read, meta, cut.JobID, entry.BracketID)
				var digest [32]byte
				if !errors.Is(err, store.ErrKeyNotFound) {
					if err != nil {
						return errors.WithStack(err)
					}
					digest = sha256.Sum256(seal)
				}
				result.Seals = append(result.Seals, digest)
			}
		}
		return nil
	})
	return result, err
}

func readV4SourceSeals(ctx context.Context, rt *clusterbootstrap.GroupRuntime, meta store.RaftControlMetadataStore,
	cut distribution.MigrationCut, raw []byte,
) (protectedV4SourceSeals, error) {
	var result protectedV4SourceSeals
	if len(raw) != 0 {
		return result, kv.ErrInvalidRequest
	}
	err := readV4Participant(ctx, rt, func(read context.Context) error {
		receipt, err := kv.ReadV4SourcePreparation(read, meta, cut.JobID)
		if err != nil {
			return errors.WithStack(err)
		}
		if err := kv.CheckV4SourceExportBinding(cut, receipt.TargetWatermark, receipt); err != nil {
			return errors.WithStack(err)
		}
		raw, err := json.Marshal(receipt)
		if err != nil {
			return errors.WithStack(err)
		}
		result.Preparation, result.Manifest, result.Fence = sha256.Sum256(raw), receipt.Manifest, receipt.FenceTS
		manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, entry := range manifest.Entries() {
			if entry.Disposition != distribution.MigrationV4Export {
				continue
			}
			digests, err := store.ReadV4SourceTerminal(read, meta, cut.JobID, entry.BracketID)
			if err != nil {
				return errors.WithStack(err)
			}
			result.Seals = append(result.Seals, distribution.MigrationSeal{
				BracketID: entry.BracketID, Header: [32]byte(digests[:32]), Seal: [32]byte(digests[32:]),
			})
		}
		return nil
	})
	return result, err
}

func registerProtectedV4Services(server grpc.ServiceRegistrar, catalog *clusterbootstrap.GroupRuntime,
	runtimes []*clusterbootstrap.GroupRuntime, token string,
) {
	participants := &protectedV4Participants{
		root: catalog, catalog: distribution.NewCatalogStore(catalog.Store), runtimes: runtimes, token: token,
	}
	pb.RegisterMigrationV4PeerServer(server, participants)
	pb.RegisterMigrationV4Server(server, protectedV4Transfer{participants: participants})
}
