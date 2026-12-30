package server

import (
	"context"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftmembership"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const dynamoReceiptEnv = "ELASTICKV_DYNAMODB_ITEM_RECEIPTS"

const dynamoReceiptGroupsEnv = "ELASTICKV_DYNAMODB_ITEM_RECEIPT_GROUPS"

func dynamoReceiptOptionForGroup(option, groups string, group uint64) (string, error) {
	if option == "" || option == "0" || groups == "" {
		return option, nil
	}
	if option != "1" {
		return "", errors.Errorf("%s must be 0 or 1", dynamoReceiptEnv)
	}
	enabled := false
	for _, token := range strings.Split(groups, ",") {
		id, err := strconv.ParseUint(strings.TrimSpace(token), 10, 64)
		if err != nil || id == 0 {
			return "", errors.Errorf("%s must contain comma-separated positive group IDs", dynamoReceiptGroupsEnv)
		}
		enabled = enabled || id == group
	}
	if enabled {
		return "1", nil
	}
	return "0", nil
}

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

// Keep the shared DistributionServer concrete for protected split gates.
// Add the durable wire capability only to successful probes on this listener,
// including static answers from the ordinary learner startup gate.
func withRuntimeReceiptCapabilities(auth nodeauth.AdminGRPCInterceptors, rt *clusterbootstrap.GroupRuntime, raftID string) nodeauth.AdminGRPCInterceptors {
	return withReceiptCapabilities(auth, clusterbootstrap.RuntimeCore(rt).SnapshotEngine(), rt.Spec.ID, raftID)
}

func withReceiptCapabilities(auth nodeauth.AdminGRPCInterceptors, engine raftengine.Engine, group uint64, id string) nodeauth.AdminGRPCInterceptors {
	if group == 0 || id == "" || !receiptRequired(engine) {
		return auth
	}
	capability := adapter.DynamoReceiptCapability(group, raftengine.DeriveNodeID(id))
	advertise := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		result, err := next(ctx, req)
		if err != nil || info.FullMethod != pb.Distribution_GetSplitMigrationCapability_FullMethodName {
			return result, err
		}
		resp, ok := result.(*pb.GetSplitMigrationCapabilityResponse)
		if !ok || resp == nil {
			return result, nil
		}
		out := proto.CloneOf(resp)
		out.Capabilities = append(out.Capabilities, capability)
		return out, nil
	}
	auth.Unary = append([]grpc.UnaryServerInterceptor{advertise}, auth.Unary...)
	return auth
}

func receiptMembershipGate(group uint64, opts kv.GRPCDialOptionsForAddress, next raftmembership.AddHook) raftmembership.AddHook {
	return raftmembership.Gate{Next: next, Check: func(ctx context.Context, id, address string) error {
		if id == "" {
			return kv.ErrDynamoReceiptInactive
		}
		return adapter.ProbeDynamoReceiptPeer(ctx, address, group, raftengine.DeriveNodeID(id), opts)
	}}
}
