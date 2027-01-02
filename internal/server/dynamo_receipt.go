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

const txnOwnersEnv = "ELASTICKV_2PC_OWNERS"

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

func (r dataGroupMVCCStartup) prepareGroupFormats(dir, receipts, owners string) error {
	if receipts != "" && receipts != "0" && receipts != "1" {
		return errors.Errorf("%s must be 0 or 1", dynamoReceiptEnv)
	}
	if owners != "" && owners != "0" && owners != "1" {
		return errors.Errorf("%s must be 0 or 1", txnOwnersEnv)
	}
	disk, err := raftbootstrap.ReadRequiredFeatures(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	required := disk.With(raftbootstrap.RequiredFeatures{DynamoReceipts: receipts == "1", TxnOwners: owners == "1"})
	if required == (raftbootstrap.RequiredFeatures{}) {
		return nil
	}
	var expected *raftbootstrap.Intent
	if r.bootstrap != nil {
		expected = &r.bootstrap.Intent
	}
	return errors.WithStack(r.owner.RequireFeatures(dir, expected, required))
}

func groupFeatures(engine raftengine.Engine) raftengine.RequiredFeatures {
	group := kv.ShardGroup{Engine: engine}
	return raftengine.RequiredFeatures{DynamoReceipts: group.RequiresDynamoItemReceipts(), TxnOwners: group.RequiresTxnOwners()}
}

// Keep the shared DistributionServer concrete for protected split gates.
// Add the durable wire capability only to successful probes on this listener,
// including static answers from the ordinary learner startup gate.
func withRuntimeReceiptCapabilities(auth nodeauth.AdminGRPCInterceptors, rt *clusterbootstrap.GroupRuntime, raftID string) nodeauth.AdminGRPCInterceptors {
	return withReceiptCapabilities(auth, clusterbootstrap.RuntimeCore(rt).SnapshotEngine(), rt.Spec.ID, raftID)
}

func withReceiptCapabilities(auth nodeauth.AdminGRPCInterceptors, engine raftengine.Engine, group uint64, id string) nodeauth.AdminGRPCInterceptors {
	features := groupFeatures(engine)
	if group == 0 || id == "" || features == (raftengine.RequiredFeatures{}) {
		return auth
	}
	capability := adapter.GroupFormatCapability(features, group, raftengine.DeriveNodeID(id))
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

func formatMembershipGate(group uint64, features raftengine.RequiredFeatures, opts kv.GRPCDialOptionsForAddress, next raftmembership.AddHook) raftmembership.AddHook {
	return raftmembership.Gate{Next: next, Check: func(ctx context.Context, id, address string) error {
		if id == "" {
			return kv.GroupFormatMismatch(features)
		}
		return adapter.ProbeGroupFormatPeer(ctx, address, features, group, raftengine.DeriveNodeID(id), opts)
	}}
}
