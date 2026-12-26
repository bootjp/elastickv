package internal

import (
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// The group listener shares TLS with public and operator clients. Exempt
// only known client calls from the peer certificate check. Their normal
// token and admission gates still apply. Keep new RPCs and in particular
// Distribution.AttestMigrationOwnership on the peer side of the boundary.
func clientGRPCMethod(method string) bool {
	switch method {
	case pb.RawKV_RawDelete_FullMethodName,
		pb.RawKV_RawGet_FullMethodName,
		pb.RawKV_RawLatestCommitTS_FullMethodName,
		pb.RawKV_RawPut_FullMethodName,
		pb.RawKV_RawScanAt_FullMethodName,
		pb.TransactionalKV_Commit_FullMethodName,
		pb.TransactionalKV_CompareAndSwap_FullMethodName,
		pb.TransactionalKV_Delete_FullMethodName,
		pb.TransactionalKV_Get_FullMethodName,
		pb.TransactionalKV_PreWrite_FullMethodName,
		pb.TransactionalKV_Put_FullMethodName,
		pb.TransactionalKV_Rollback_FullMethodName,
		pb.TransactionalKV_Scan_FullMethodName:
		return true
	case pb.Distribution_AbandonSplitJob_FullMethodName,
		pb.Distribution_GetCatalogCapabilities_FullMethodName,
		pb.Distribution_GetIntersectingRoutes_FullMethodName,
		pb.Distribution_GetRouteOwnership_FullMethodName,
		pb.Distribution_GetRoute_FullMethodName,
		pb.Distribution_GetSplitJob_FullMethodName,
		pb.Distribution_GetSplitMigrationCapability_FullMethodName,
		pb.Distribution_GetTimestamp_FullMethodName,
		pb.Distribution_ListRoutes_FullMethodName,
		pb.Distribution_ListSplitJobs_FullMethodName,
		pb.Distribution_RetrySplitJob_FullMethodName,
		pb.Distribution_SplitRange_FullMethodName,
		pb.Distribution_StartSplitMigration_FullMethodName,
		pb.Distribution_ValidateTimestamp_FullMethodName,
		pb.Distribution_WatchCatalog_FullMethodName:
		return true
	case pb.Admin_AuditRedisLegacyMetadata_FullMethodName,
		pb.Admin_BeginBackup_FullMethodName,
		pb.Admin_EndBackup_FullMethodName,
		pb.Admin_GetAdapterSummary_FullMethodName,
		pb.Admin_GetClusterOverview_FullMethodName,
		pb.Admin_GetKeyVizMatrix_FullMethodName,
		pb.Admin_GetNodeVersion_FullMethodName,
		pb.Admin_GetRaftGroups_FullMethodName,
		pb.Admin_GetRedisLegacyMetadataPasses_FullMethodName,
		pb.Admin_GetRouteDetail_FullMethodName,
		pb.Admin_ListAdaptersAndScopes_FullMethodName,
		pb.Admin_RenewBackup_FullMethodName,
		pb.Admin_SetAutoSplitEnabled_FullMethodName,
		pb.Admin_StreamBackup_FullMethodName,
		pb.Admin_StreamEvents_FullMethodName,
		pb.EncryptionAdmin_BootstrapEncryption_FullMethodName,
		pb.EncryptionAdmin_EnableRaftEnvelope_FullMethodName,
		pb.EncryptionAdmin_EnableStorageEnvelope_FullMethodName,
		pb.EncryptionAdmin_GetCapability_FullMethodName,
		pb.EncryptionAdmin_GetSidecarState_FullMethodName,
		pb.EncryptionAdmin_RegisterEncryptionWriter_FullMethodName,
		pb.EncryptionAdmin_ResyncSidecar_FullMethodName,
		pb.EncryptionAdmin_RotateDEK_FullMethodName,
		pb.RaftAdmin_AddLearner_FullMethodName,
		pb.RaftAdmin_AddVoter_FullMethodName,
		pb.RaftAdmin_Configuration_FullMethodName,
		pb.RaftAdmin_PromoteLearner_FullMethodName,
		pb.RaftAdmin_RemoveServer_FullMethodName,
		pb.RaftAdmin_Status_FullMethodName,
		pb.RaftAdmin_TransferLeadership_FullMethodName:
		return true
	case pb.LegacyRedisFenceGC_Apply_FullMethodName,
		pb.LegacyRedisFenceGC_Inspect_FullMethodName,
		pb.LegacyRedisFenceGC_Progress_FullMethodName,
		pb.RedisTxnCleanup_Apply_FullMethodName,
		pb.RedisTxnCleanup_Inspect_FullMethodName:
		return true
	case "/grpc.health.v1.Health/Check", "/grpc.health.v1.Health/Watch", "/grpc.health.v1.Health/List",
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo":
		return true
	default:
		return false
	}
}

func requirePeerTLS(ctx context.Context, method string) error {
	if clientGRPCMethod(method) {
		return nil
	}
	if remote, ok := peer.FromContext(ctx); ok && remote != nil {
		info, ok := remote.AuthInfo.(credentials.TLSInfo)
		if ok && info.State.HandshakeComplete && len(info.State.PeerCertificates) > 0 && len(info.State.VerifiedChains) > 0 {
			return nil
		}
	}
	return errors.WithStack(status.Error(codes.Unauthenticated, "verified gRPC peer certificate required"))
}

func peerTLSUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if err := requirePeerTLS(ctx, info.FullMethod); err != nil {
		return nil, err
	}
	return next(ctx, req)
}

func peerTLSStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if err := requirePeerTLS(stream.Context(), info.FullMethod); err != nil {
		return err
	}
	return next(srv, stream)
}
