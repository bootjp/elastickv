package adapter

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// voterSuffrage is the raftengine.Server suffrage of a voting member.
const voterSuffrage = "voter"

type SplitMigrationCapabilityPeer struct {
	ID      string
	Address string
}

type SplitMigrationCapabilityPeerSource func(context.Context) ([]SplitMigrationCapabilityPeer, error)

type SplitMigrationCapabilityProbe func(context.Context, string) error

func SplitMigrationCapabilityPeersFromConfiguration(cfg raftengine.Configuration) []SplitMigrationCapabilityPeer {
	servers := cfg.Servers
	if len(servers) == 0 {
		return nil
	}
	peers := make([]SplitMigrationCapabilityPeer, 0, len(servers))
	seen := make(map[string]struct{}, len(servers))
	for _, server := range servers {
		key := server.ID + "\x00" + server.Address
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		id := server.ID
		if id == "" {
			id = server.Address
		}
		peers = append(peers, SplitMigrationCapabilityPeer{
			ID:      id,
			Address: server.Address,
		})
	}
	return peers
}

func NewSplitMigrationCapabilityGate(
	source SplitMigrationCapabilityPeerSource,
	timeout time.Duration,
	probe SplitMigrationCapabilityProbe,
	localGate SplitMigrationCapabilityGate,
) SplitMigrationCapabilityGate {
	if probe == nil {
		probe = ProbeSplitMigrationCapabilityPeer
	}
	return func(ctx context.Context) error {
		if localGate != nil {
			if err := localGate(ctx); err != nil {
				return status.Errorf(codes.FailedPrecondition, "split migration local readiness is not available: %v", err)
			}
		}
		if source == nil {
			return status.Error(codes.FailedPrecondition, "split migration capability peers are not configured")
		}
		peers, err := source(ctx)
		if err != nil {
			return status.Errorf(codes.FailedPrecondition, "split migration capability peers are not available: %v", err)
		}
		if len(peers) == 0 {
			return status.Error(codes.FailedPrecondition, "split migration capability peers are not configured")
		}
		for _, peer := range peers {
			peerCtx := ctx
			cancel := func() {}
			if timeout > 0 {
				var cancelCtx context.CancelFunc
				peerCtx, cancelCtx = context.WithTimeout(ctx, timeout)
				cancel = cancelCtx
			}
			err := probe(peerCtx, peer.Address)
			cancel()
			if err != nil {
				return status.Errorf(codes.FailedPrecondition, "split migration capability peer %s is not ready: %v", peer.ID, err)
			}
		}
		return nil
	}
}

func ProbeSplitMigrationCapabilityPeer(ctx context.Context, address string) error {
	return ProbeSplitMigrationCapabilityPeerWithDial(ctx, address)
}

func ProbeSplitMigrationCapabilityPeerWithDial(ctx context.Context, address string, providers ...kv.GRPCDialOptionsForAddress) error {
	if strings.TrimSpace(address) == "" {
		return errors.New("empty split migration capability peer address")
	}
	conn, err := kv.NewGRPCClient(address, providers...)
	if err != nil {
		return errors.Wrapf(err, "dial split migration capability peer %s", address)
	}
	defer func() {
		_ = conn.Close()
	}()
	resp, err := pb.NewDistributionClient(conn).GetSplitMigrationCapability(ctx, &pb.GetSplitMigrationCapabilityRequest{})
	if err != nil {
		return errors.Wrapf(err, "probe split migration capability peer %s", address)
	}
	if resp == nil || !resp.GetMigrationCapable() {
		return errors.New("peer does not advertise split migration capability")
	}
	if !slices.Contains(resp.GetCapabilities(), SplitMigrationCapabilityV2) {
		return errors.Errorf("peer does not advertise %s", SplitMigrationCapabilityV2)
	}
	return nil
}

func ProbeTxnAttemptCapabilityPeerWithDial(ctx context.Context, address string, providers ...kv.GRPCDialOptionsForAddress) error {
	return probeAttemptCapabilities(ctx, address, "", nil, providers...)
}

// DynamoReceiptCapability binds the capability to a native listener and node.
func DynamoReceiptCapability(group, member uint64) string {
	return fmt.Sprintf("cap_dynamodb_item_receipt_v1/%d/%d", group, member)
}

// GroupFormatCapability requires an exact match, since even a superset
// sends an incompatible Raft envelope. Keep the original receipt-only ID.
func GroupFormatCapability(features raftengine.RequiredFeatures, group, member uint64) string {
	switch {
	case features.TxnOwners && features.DynamoReceipts:
		return fmt.Sprintf("cap_dynamodb_item_receipt_v1_txn_owner_v1/%d/%d", group, member)
	case features.TxnOwners:
		return fmt.Sprintf("cap_txn_owner_v1/%d/%d", group, member)
	case features.DynamoReceipts:
		return DynamoReceiptCapability(group, member)
	default:
		return ""
	}
}

func ProbeDynamoReceiptPeer(ctx context.Context, address string, group, member uint64, providers ...kv.GRPCDialOptionsForAddress) error {
	return ProbeGroupFormatPeer(ctx, address, raftengine.RequiredFeatures{DynamoReceipts: true}, group, member, providers...)
}

func ProbeGroupFormatPeer(ctx context.Context, address string, features raftengine.RequiredFeatures, group, member uint64, providers ...kv.GRPCDialOptionsForAddress) error {
	capability := GroupFormatCapability(features, group, member)
	if group == 0 || member == 0 || capability == "" {
		return errors.New("invalid group format probe")
	}
	return probeAttemptCapabilities(ctx, address, capability, kv.GroupFormatMismatch(features), providers...)
}

func probeAttemptCapabilities(ctx context.Context, address, extra string, mismatch error, providers ...kv.GRPCDialOptionsForAddress) error {
	if strings.TrimSpace(address) == "" {
		return errors.New("empty transaction attempt capability peer address")
	}
	conn, err := kv.NewGRPCClient(address, providers...)
	if err != nil {
		return errors.Wrapf(err, "dial transaction attempt capability peer %s", address)
	}
	defer func() { _ = conn.Close() }()
	resp, err := pb.NewDistributionClient(conn).GetSplitMigrationCapability(ctx, &pb.GetSplitMigrationCapabilityRequest{})
	if err != nil {
		return errors.Wrapf(err, "probe transaction attempt capability peer %s", address)
	}
	if resp == nil || !slices.Contains(resp.GetCapabilities(), TxnAttemptCapabilityV1) {
		return errors.Errorf("peer does not advertise %s", TxnAttemptCapabilityV1)
	}
	if extra != "" && !slices.Contains(resp.GetCapabilities(), extra) {
		return errors.Wrapf(mismatch, "peer does not advertise %s", extra)
	}
	return nil
}

type SplitPromotionLeaderResolver func(distribution.SplitJob) (string, error)

type SplitMigrationLeaderResolver func(uint64) (string, error)

func SplitPromotionTargetLeaderResolver(shardGroups map[uint64]*kv.ShardGroup) SplitPromotionLeaderResolver {
	return func(job distribution.SplitJob) (string, error) {
		sg := shardGroups[job.TargetGroupID]
		if sg == nil || sg.Engine == nil {
			return "", errors.Wrapf(kv.ErrLeaderNotFound, "split promotion target group %d", job.TargetGroupID)
		}
		addr := strings.TrimSpace(sg.Engine.Leader().Address)
		if addr == "" {
			return "", errors.Wrapf(kv.ErrLeaderNotFound, "split promotion target group %d", job.TargetGroupID)
		}
		return addr, nil
	}
}

func SplitMigrationGroupLeaderResolver(shardGroups map[uint64]*kv.ShardGroup) SplitMigrationLeaderResolver {
	return func(groupID uint64) (string, error) {
		sg := shardGroups[groupID]
		if sg == nil || sg.Engine == nil {
			return "", errors.Wrapf(kv.ErrLeaderNotFound, "split migration group %d", groupID)
		}
		addr := strings.TrimSpace(sg.Engine.Leader().Address)
		if addr == "" {
			return "", errors.Wrapf(kv.ErrLeaderNotFound, "split migration group %d", groupID)
		}
		return addr, nil
	}
}

func NewSplitPromotionGRPCClientFactory(resolve SplitPromotionLeaderResolver, connCache *kv.GRPCConnCache, token string) SplitPromotionClientFactory {
	return func(_ context.Context, job distribution.SplitJob) (SplitPromotionClient, error) {
		if resolve == nil {
			return nil, errors.New("split promotion leader resolver is not configured")
		}
		if connCache == nil {
			return nil, errors.New("split promotion gRPC connection cache is not configured")
		}
		addr, err := resolve(job)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		conn, err := connCache.ConnFor(addr)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return newSplitMigrationInternalClient(conn, token), nil
	}
}

func NewSplitMigrationGRPCClientFactory(resolve SplitMigrationLeaderResolver, connCache *kv.GRPCConnCache, token string) SplitMigrationClientFactory {
	groupClient := NewSplitMigrationGroupGRPCClientFactory(resolve, connCache, token)
	return func(ctx context.Context, job distribution.SplitJob, sourceGroupID uint64) (SplitMigrationClient, SplitMigrationClient, error) {
		source, err := groupClient(ctx, sourceGroupID)
		if err != nil {
			return nil, nil, err
		}
		target, err := groupClient(ctx, job.TargetGroupID)
		if err != nil {
			return nil, nil, err
		}
		return source, target, nil
	}
}

func NewSplitMigrationGroupGRPCClientFactory(resolve SplitMigrationLeaderResolver, connCache *kv.GRPCConnCache, token string) SplitMigrationGroupClientFactory {
	return func(_ context.Context, groupID uint64) (SplitMigrationClient, error) {
		if resolve == nil {
			return nil, errors.New("split migration leader resolver is not configured")
		}
		if connCache == nil {
			return nil, errors.New("split migration gRPC connection cache is not configured")
		}
		addr, err := resolve(groupID)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		conn, err := connCache.ConnFor(addr)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return newSplitMigrationInternalClient(conn, token), nil
	}
}

func NewSplitMigrationGRPCVoterFactory(shardGroups map[uint64]*kv.ShardGroup, connCache *kv.GRPCConnCache, token string) SplitMigrationVoterFactory {
	return func(ctx context.Context, groupID uint64) ([]SplitMigrationVoter, error) {
		sg := shardGroups[groupID]
		if sg == nil || sg.Engine == nil {
			return nil, errors.Wrapf(kv.ErrLeaderNotFound, "split migration group %d", groupID)
		}
		if connCache == nil {
			return nil, errors.New("split migration voter gRPC connection cache is not configured")
		}
		cfg, err := sg.Engine.Configuration(ctx)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		voters := make([]SplitMigrationVoter, 0, len(cfg.Servers))
		for _, member := range cfg.Servers {
			if member.Suffrage != voterSuffrage {
				continue
			}
			voter, err := splitMigrationVoter(groupID, member, connCache, token)
			if err != nil {
				return nil, err
			}
			voters = append(voters, voter)
		}
		if len(voters) == 0 {
			return nil, errors.Errorf("split migration group %d has no voters", groupID)
		}
		return voters, nil
	}
}

func splitMigrationVoter(groupID uint64, member raftengine.Server, connCache *kv.GRPCConnCache, token string) (SplitMigrationVoter, error) {
	addr := strings.TrimSpace(member.Address)
	if member.ID == "" || addr == "" {
		return SplitMigrationVoter{}, errors.Errorf("split migration group %d has voter with missing id/address", groupID)
	}
	conn, err := connCache.ConnFor(addr)
	if err != nil {
		return SplitMigrationVoter{}, errors.WithStack(err)
	}
	return SplitMigrationVoter{ID: member.ID, Address: addr, Client: newSplitMigrationInternalClient(conn, token)}, nil
}
