package server

import (
	"context"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftmembership"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

const dynamoReceiptEnv = "ELASTICKV_DYNAMODB_ITEM_RECEIPTS"

func (r dataGroupMVCCStartup) prepareDynamoReceipts(dir, option string) error {
	if option != "" && option != "0" && option != "1" {
		return errors.Errorf("%s must be 0 or 1", dynamoReceiptEnv)
	}
	required, err := raftbootstrap.DynamoReceiptFence(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	if !required && option != "1" {
		return nil
	}
	var expected *raftbootstrap.Intent
	if r.bootstrap != nil {
		expected = &r.bootstrap.Intent
	}
	return errors.WithStack(r.owner.RequireDynamoReceipts(dir, expected))
}

func receiptRequired(engine raftengine.Engine) bool {
	gate, ok := engine.(interface{ RequiresDynamoItemReceipts() bool })
	return ok && gate.RequiresDynamoItemReceipts()
}

// Every Raft listener serves the shared distribution service. Scope the
// additional capability to this listener, never all groups on the host.
type receiptPeer struct {
	pb.DistributionServer
	capability string
}

func receiptDistributionServer(base pb.DistributionServer, engine raftengine.Engine, group uint64, id string) pb.DistributionServer {
	if group == 0 || id == "" {
		return base
	}
	peer := receiptPeer{DistributionServer: base}
	if receiptRequired(engine) {
		peer.capability = adapter.DynamoReceiptCapability(group, raftengine.DeriveNodeID(id))
	}
	return peer
}

// PreJoinReceiptCapabilities advertises only immutable wire support. It
// never calls the migration runtime or claims a learner is ready for work.
func (p receiptPeer) PreJoinReceiptCapabilities() []string {
	capabilities := []string{adapter.TxnAttemptCapabilityV1}
	if p.capability != "" {
		capabilities = append(capabilities, p.capability)
	}
	return capabilities
}

func (p receiptPeer) GetSplitMigrationCapability(ctx context.Context, req *pb.GetSplitMigrationCapabilityRequest) (*pb.GetSplitMigrationCapabilityResponse, error) {
	resp, err := p.DistributionServer.GetSplitMigrationCapability(ctx, req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if p.capability != "" {
		resp.Capabilities = append(resp.Capabilities, p.capability)
	}
	return resp, nil
}

func receiptMembershipGate(group uint64, opts kv.GRPCDialOptionsForAddress, next raftmembership.AddHook) raftmembership.AddHook {
	return raftmembership.Gate{Next: next, Check: func(ctx context.Context, id, address string) error {
		if id == "" {
			return kv.ErrDynamoReceiptInactive
		}
		return adapter.ProbeDynamoReceiptPeer(ctx, address, group, raftengine.DeriveNodeID(id), opts)
	}}
}
