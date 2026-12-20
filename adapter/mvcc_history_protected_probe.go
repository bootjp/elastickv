package adapter

import (
	"context"
	"slices"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func WithProtectedMVCCHistoryProbe(probe mvccHistoryPeerProbe) InternalOption {
	return func(i *Internal) { i.protectedMVCCHistoryProbe = probe }
}

func (i *Internal) scopedHistoryProbe(ctx context.Context) (bool, error) {
	meta, ok := i.store.(store.RaftControlMetadataStore)
	if !ok {
		return false, nil
	}
	policy, _, err := store.ReadRoutePolicy(ctx, meta)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if policy.Identity.Group != i.migrationExportGroupID {
		return false, errors.WithStack(store.ErrMigrationOwnership)
	}
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return false, err
	}
	if err := kv.VerifyAppliedBootstrapConfiguration(conf, policy.Configuration); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

func (i *Internal) requestMVCCHistoryReport(ctx context.Context, peer raftengine.NativeConfigurationMember,
	req *pb.ProbeMigrationStateRequest,
) (*pb.ProbeMigrationStateResponse, error) {
	scoped, err := i.scopedHistoryProbe(ctx)
	if err != nil {
		return nil, err
	}
	if !scoped {
		if i.mvccHistoryProbe == nil {
			return nil, errors.WithStack(store.ErrNotSupported)
		}
		return i.mvccHistoryProbe(ctx, peer.Address, req)
	}
	if local, ok := i.leader.(interface{ MVCCHistoryReplica() uint64 }); ok && peer.ID == local.MVCCHistoryReplica() {
		want, _, err := kv.MigrationV4HistoryProbe(req, i.migrationExportGroupID)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return i.probeMVCCHistoryHoldState(ctx, req, want)
	}
	if i.protectedMVCCHistoryProbe == nil {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	return i.protectedMVCCHistoryProbe(ctx, peer.Address, req)
}

func (i *Internal) authorizeMVCCHistoryProbe(ctx context.Context, req *pb.ProbeMigrationStateRequest) error {
	scoped, err := i.scopedHistoryProbe(ctx)
	if err != nil {
		return err
	}
	receipt := peersession.CapturedReceipt(ctx)
	if (!scoped && receipt == nil) || (scoped && i.matchesScopedHistoryProbe(ctx, receipt, req)) {
		return nil
	}
	return errors.WithStack(status.Error(codes.PermissionDenied, "protected history probe requires a scoped peer session"))
}

func (i *Internal) matchesScopedHistoryProbe(ctx context.Context, receipt *peersession.Receipt, req *pb.ProbeMigrationStateRequest) bool {
	local, ok := i.leader.(interface{ MVCCHistoryReplica() uint64 })
	if !ok || receipt == nil {
		return false
	}
	hold, digest, err := kv.MigrationV4HistoryProbe(req, i.migrationExportGroupID)
	if err != nil {
		return false
	}
	message := receipt.Message()
	if message.Group != i.migrationExportGroupID || message.To != local.MVCCHistoryReplica() ||
		message.Traffic != peersession.Probe || message.Declaration != digest {
		return false
	}
	return i.isAppliedHistoryProbePeer(message.From, hold.ConfigurationIndex) && receipt.Check(ctx) == nil
}

func (i *Internal) isAppliedHistoryProbePeer(sender, configuration uint64) bool {
	conf, err := i.mvccHistoryConfiguration()
	return err == nil && conf.Index == configuration && (slices.Contains(conf.Voters, sender) || slices.Contains(conf.Learners, sender))
}
