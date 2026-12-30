package server

import (
	"context"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDynamoReceiptLostForwardedReply(t *testing.T) {
	t.Setenv(dynamoReceiptEnv, "1")
	t.Setenv(dynamoReceiptGroupsEnv, "")
	t.Setenv("ELASTICKV_DYNAMODB_ONEPHASE_DEDUP", "1")
	const groupID = 1
	ids := []uint64{groupID}
	endpoints, listeners := allocateBootstrapE2EMultiGroupEndpoints(t, 3, ids)
	peers := bootstrapGroupPeersArg(endpoints, ids)
	ctx, cancel := context.WithCancel(t.Context())
	var nodes []*bootstrapE2ENode
	t.Cleanup(func() { cancel(); closeBootstrapE2ENodes(t, nodes) })

	var forwards atomic.Uint32
	dropped := make(chan *pb.ForwardResponse, 1)
	auth := nodeauth.AdminGRPCInterceptors{Unary: []grpc.UnaryServerInterceptor{dropCommittedDynamoReply(&forwards, dropped)}}

	api := receiptCluster{t: t}
	for i, ep := range endpoints {
		node, err := startBootstrapE2EMultiGroupNode(t.TempDir(), ep, listeners[i], true, ids, peers, noderuntime.RaftEngineEtcd, bootstrapE2EMigrationConfig{auth: auth})
		require.NoError(t, err)
		nodes = append(nodes, node)
		groups := make(map[uint64]*kv.ShardGroup, len(node.runtimes))
		for _, runtime := range node.runtimes {
			groups[runtime.Spec.ID] = &kv.ShardGroup{Engine: runtime.Engine, Store: runtime.Store}
		}
		runner := runtimeServerRunner{ctx: ctx, eg: node.eg, runtimes: node.runtimes, shardGroups: groups}
		runner.startTxnAttemptActivationWorkers()
		api.nodes = append(api.nodes, receiptProcess{bootstrapE2EEndpoint: bootstrapE2EEndpoint{dynamoAddr: ep.dynamoAddr}})
	}

	leader := waitForGroupLeader(t, nodes, groupID, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	follower := (leader + 1) % len(nodes)
	key := []byte(store.ReplicatedControlPrefix + "dynamodb-item-receipt-v1")
	readControl := store.WithInternalControlRead(ctx, key)
	for _, node := range nodes {
		require.Eventually(t, func() bool {
			raw, err := node.runtimes[0].Store.GetAt(readControl, key, math.MaxUint64)
			group, ok := raftengine.DynamoReceiptActivationGroup(raw)
			return err == nil && ok && group == groupID
		}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	}
	api.call(leader, "CreateTable", `{"TableName":"receipt-test","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)
	const get = `{"TableName":"receipt-test","Key":{"id":{"S":"item"}},"ConsistentRead":true}`
	require.JSONEq(t, "{}", string(api.call(follower, "GetItem", get)))

	updateCtx, stop := context.WithTimeout(ctx, bootstrapE2EWaitTimeout)
	defer stop()
	body := strings.NewReader(`{"TableName":"receipt-test","Key":{"id":{"S":"item"}},"UpdateExpression":"ADD visits :one","ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"ALL_NEW"}`)
	req, err := http.NewRequestWithContext(updateCtx, http.MethodPost, "http://"+endpoints[follower].dynamoAddr+"/", body)
	require.NoError(t, err)
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.UpdateItem")
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	response, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	output, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Len(t, dropped, 1, "must discard a successful owner reply")
	receipt := <-dropped
	require.Equal(t, http.StatusOK, response.StatusCode, string(output))
	require.JSONEq(t, `{"Attributes":{"id":{"S":"item"},"visits":{"N":"1"}}}`, string(output))
	require.JSONEq(t, `{"Item":{"id":{"S":"item"},"visits":{"N":"1"}}}`, string(api.call(leader, "GetItem", get)))
	require.Equal(t, uint32(1), forwards.Load())

	receipts := api.scan(nodes[leader].runtimes[0].Store, "!txn|meta|ddb-item|")
	require.Len(t, receipts, 1)
	timestamp, ok, err := nodes[leader].runtimes[0].Store.LatestCommitTS(ctx, receipts[0].Key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, receipt.GetCommitTs(), timestamp)
}

func dropCommittedDynamoReply(forwards *atomic.Uint32, dropped chan<- *pb.ForwardResponse) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		result, err := next(ctx, req)
		forward, ok := req.(*pb.ForwardRequest)
		if !ok || info.FullMethod != pb.Internal_Forward_FullMethodName || !slices.ContainsFunc(forward.GetRequests(), kv.HasDynamoItemMeta) {
			return result, err
		}
		response, _ := result.(*pb.ForwardResponse)
		if forwards.Add(1) != 1 || err != nil || !response.GetSuccess() || response.GetCommitIndex() == 0 || response.GetCommitTs() == 0 {
			return result, err
		}
		dropped <- response
		return nil, status.Error(codes.Unavailable, "discarded committed item response")
	}
}
