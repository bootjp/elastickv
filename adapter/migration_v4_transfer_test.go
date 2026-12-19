package adapter

import (
	"context"
	"crypto/sha256"
	"sync"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func transferBytes(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	require.NoError(t, err)
	return b
}

type transferPeer struct {
	pb.UnimplementedMigrationV4Server
	mu          sync.Mutex
	header      [32]byte
	lose, wrong bool
	pages       map[uint64][32]byte
	seals       int
}

func (p *transferPeer) OpenJob(context.Context, *pb.MigrationV4AuthenticatedHeader) (*pb.MigrationV4HeaderAck, error) {
	return &pb.MigrationV4HeaderAck{HeaderDigest: p.header[:]}, nil
}
func (p *transferPeer) StagePage(_ context.Context, page *pb.MigrationV4Page) (*pb.MigrationV4PageAck, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	raw, err := proto.Marshal(page)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if old, ok := p.pages[page.Sequence]; ok && old != digest {
		return nil, status.Error(codes.FailedPrecondition, "conflicting page")
	}
	p.pages[page.Sequence] = digest
	if p.lose {
		p.lose = false
		return nil, status.Error(codes.Unavailable, "lost ack")
	}
	if p.wrong {
		digest[0]++
	}
	return &pb.MigrationV4PageAck{HeaderDigest: p.header[:], Sequence: page.Sequence, PageDigest: digest[:]}, nil
}
func (p *transferPeer) SealBracket(_ context.Context, seal *pb.MigrationV4Seal) (*pb.MigrationV4SealAck, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	raw, err := proto.Marshal(seal)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	p.seals++
	return &pb.MigrationV4SealAck{HeaderDigest: p.header[:], SealDigest: digest[:]}, nil
}

func TestMigrationV4TransferReplay(t *testing.T) {
	h := &pb.MigrationV4JobHeader{JobId: 1, SourceGroupId: 2, TargetGroupId: 3, BracketId: 1, SourceLineage: []byte("source"), TargetLineage: []byte("target"),
		OwnershipGeneration: "generation", DescriptorDigest: make([]byte, 32), SourceConfigurationIndex: 1, TargetConfigurationIndex: 2,
		RouteStart: []byte("a"), RouteEnd: []byte("z"), PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
		SourceHoldId: []byte("hold-a"), TargetHoldId: []byte("hold-b"), HistoryFloor: 1, FencedCut: 10}
	id := sha256.Sum256(transferBytes(t, h))
	peer := &transferPeer{header: id, lose: true, pages: make(map[uint64][32]byte)}
	srv := grpc.NewServer(MigrationV4CodecOption(false))
	pb.RegisterMigrationV4Server(srv, peer)
	_, conn := serveCASRPC(t, srv)
	client := pb.NewMigrationV4Client(conn)
	cursor := &pb.MigrationV4Cursor{RawKey: []byte("b"), OriginalTs: 5}
	empty := sha256.Sum256(nil)
	events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{{RawKey: []byte("k"), OriginalTs: 6, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("v")}}}
	stream := sha256.Sum256(transferBytes(t, events))
	pages := [][]byte{
		transferBytes(t, &pb.MigrationV4Page{HeaderDigest: id[:], Sequence: 1, NextCursor: cursor, EventDigest: empty[:], OrderedEvents: &pb.MigrationV4Events{}}),
		transferBytes(t, &pb.MigrationV4Page{HeaderDigest: id[:], Sequence: 2, PriorCursor: cursor, Terminal: true, EventDigest: stream[:], OrderedEvents: events}),
	}
	seal := &pb.MigrationV4Seal{HeaderDigest: id[:], TerminalSequence: 2, RangeEnd: h.PhysicalEnd, EventCount: 1, StreamDigest: stream[:]}
	source := CommittedBracket{Header: transferBytes(t, &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("test")}), Seal: transferBytes(t, seal),
		Page: func(_ context.Context, header [32]byte, seq uint64) ([]byte, error) {
			require.Equal(t, id, header)
			return pages[seq-1], nil
		}}
	_, err := TransferCommittedBracket(t.Context(), client, source)
	require.Equal(t, codes.Unavailable, status.Code(err))
	peer.mu.Lock()
	peer.wrong = true
	peer.mu.Unlock()
	_, err = TransferCommittedBracket(t.Context(), client, source)
	require.ErrorIs(t, err, errBracketMismatch)
	peer.mu.Lock()
	peer.wrong = false
	peer.mu.Unlock()
	wrong := source
	seal.EventCount++
	wrong.Seal = transferBytes(t, seal)
	_, err = TransferCommittedBracket(t.Context(), client, wrong)
	require.ErrorIs(t, err, errBracketMismatch)
	peer.mu.Lock()
	staged := len(peer.pages)
	peer.mu.Unlock()
	require.Equal(t, 1, staged)
	receipt, err := TransferCommittedBracket(t.Context(), client, source)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(source.Seal), receipt)
	peer.mu.Lock()
	defer peer.mu.Unlock()
	require.Len(t, peer.pages, 2)
	require.Equal(t, 1, peer.seals)
}
